using System.Globalization;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>Queue behaviour: lease duration, delivery limit before dead-lettering.</summary>
public sealed record QueueOptions
{
    public TimeSpan DefaultLeaseDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>A message whose lease count reaches this value is moved to the dead-letter log.</summary>
    public int MaxDeliveries { get; init; } = 5;

    /// <summary>Messages older than this when they are about to be delivered are moved to the dead-letter log. Null disables expiry.</summary>
    public TimeSpan? MessageTtl { get; init; }

    /// <summary>
    /// The most messages that may wait in the queue. Past it, the oldest of the lowest priority are dead-lettered when a
    /// consumer next asks. Messages that are leased or delayed do not count. Null means no limit.
    /// </summary>
    public int? MaxLength { get; init; }

    /// <summary>
    /// With <see cref="MaxLength"/>: a full queue refuses what is put straight into it (<see cref="QueueFullException"/>)
    /// instead of dead-lettering its oldest. What routing rules and exchanges bring is taken anyway.
    /// </summary>
    public bool RejectWhenFull { get; init; }

    /// <summary>
    /// A new queue takes only what is published from now on. Without it, it starts at the oldest record still in the
    /// log and takes everything its rules match.
    /// </summary>
    public bool FromNow { get; init; }

    /// <summary>
    /// Dead-letter exchange: when set, each dead-lettered message is also published to this topic in the main log,
    /// so a routing rule can send it to another queue (for example a "failed" queue). Null disables it.
    /// </summary>
    public string? DeadLetterTopic { get; init; }

    /// <summary>
    /// Kept with the queue, on disk and on every node of a cluster, for whoever serves it (the AMQP server keeps the
    /// arguments of the declaration here). The broker does not read it.
    /// </summary>
    public string? ClientData { get; init; }
}

/// <summary>A queue that refuses when full is full.</summary>
public sealed class QueueFullException(string queue) : InvalidOperationException($"Queue '{queue}' is full.");

/// <summary>An exclusive checkout of one message. The token is required for <see cref="QueueLeaseEngine.Ack"/> and <see cref="QueueLeaseEngine.Nack"/>.</summary>
public sealed record Lease(string Token, long Offset, MessageEnvelope Message, long ExpiresAtMs, int Attempt);

/// <summary>Point-in-time counters for a queue.</summary>
public sealed record QueueStats(long Watermark, long Cursor, int Ready, int InFlight, int Delayed, int DoneAboveWatermark);

/// <summary>
/// RabbitMQ-style queue semantics over a shared partition log.
/// <list type="bullet">
/// <item><description>Checkout is exclusive: a message is leased with a token until ACK, NACK or lease expiry.</description></item>
/// <item><description>NACK can delay redelivery. Expired leases are reclaimed automatically.</description></item>
/// <item><description>After <see cref="QueueOptions.MaxDeliveries"/> leases, a message is written to the dead-letter log.</description></item>
/// <item><description>The committed watermark is the lowest offset that is still outstanding; it never moves past an un-ACKed message.</description></item>
/// </list>
/// Every state transition is appended to <c>queue.journal</c> before it is applied, so a crash replays to the same state.
/// Leases in flight at crash time are returned to the ready set on recovery (at-least-once delivery).
/// </summary>
public sealed class QueueLeaseEngine : IDisposable
{
    private const int ScanBatchSize = 64;

    private readonly MacbethBroker? _owner;
    private readonly System.Collections.Concurrent.ConcurrentQueue<MessageEnvelope> _announce = new(); // dead-letter publications
    private readonly PartitionLog _log;
    private readonly PartitionLog? _deadLetterLog;
    private readonly string _journalPath;
    private readonly Func<long> _clockMs;
    private readonly Func<string, long, bool>? _exchangeAccepts;
    private readonly object _gate = new();

    private readonly ReadyQueue _ready = new();
    private readonly HashSet<long> _preQueued = new();
    // What was put in this queue directly (not taken by a rule), with its priority; kept until the message is done.
    private readonly Dictionary<long, int> _priorities = new();
    private readonly Dictionary<long, int> _deadPriorities = new(); // dead-letter offset -> priority, when above 0
    private readonly Dictionary<long, Lease> _inFlight = new();
    private readonly Dictionary<string, long> _tokens = new(StringComparer.Ordinal);
    private readonly Dictionary<long, long> _delayed = new();          // offset -> readyAtMs
    private readonly Dictionary<long, int> _attempts = new();
    private readonly HashSet<long> _done = new();                       // completed offsets >= watermark
    private readonly FileStream _journal;

    private long _cursor;
    private long _watermark;
    private bool _disposed;

    public QueueLeaseEngine(
        string name,
        PartitionLog log,
        string stateDirectory,
        IReadOnlyList<RoutingRule>? rules = null,
        PartitionLog? deadLetterLog = null,
        QueueOptions? options = null,
        Func<long>? clockMs = null,
        Func<string, long, bool>? exchangeAccepts = null)
        : this(name, log, stateDirectory, rules, deadLetterLog, options, clockMs, exchangeAccepts, owner: null)
    {
    }

    internal QueueLeaseEngine(
        string name,
        PartitionLog log,
        string stateDirectory,
        IReadOnlyList<RoutingRule>? rules,
        PartitionLog? deadLetterLog,
        QueueOptions? options,
        Func<long>? clockMs,
        Func<string, long, bool>? exchangeAccepts,
        MacbethBroker? owner)
    {
        _owner = owner;
        _exchangeAccepts = exchangeAccepts;
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _deadLetterLog = deadLetterLog;
        _options = options ?? new QueueOptions();
        Validate(_options);
        Name = name;
        Rules = rules ?? [];
        _clockMs = clockMs ?? (() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

        Directory.CreateDirectory(stateDirectory);
        _journalPath = Path.Combine(stateDirectory, "queue.journal");

        _cursor = _log.EarliestOffset;
        _watermark = _cursor;
        var isNew = !File.Exists(_journalPath);
        Replay();

        _journal = new FileStream(_journalPath, FileMode.Append, FileAccess.Write, FileShare.Read);
        if (isNew && Options.FromNow)
        {
            _cursor = _watermark = _log.NextOffset;
            AppendJournalUnlocked($"C {_cursor}");
            AppendJournalUnlocked($"W {_watermark}");
        }
    }

    /// <summary>A queue of a cluster that mixes .NET and Rust nodes: the messages are in <see cref="PortableQueue"/>.</summary>
    internal QueueLeaseEngine(string name, PortableQueue portable, MacbethBroker owner)
    {
        _portable = portable;
        _owner = owner;
        _log = null!;
        _journalPath = null!;
        _journal = null!;
        _clockMs = () => Replicating.Now;
        Name = name;
        Rules = [];
    }

    private readonly PortableQueue? _portable;

    public string Name { get; }

    /// <summary>Records published to an exchange are taken through bindings only; all the others through the queue rules.</summary>
    private bool Takes(string topic, long offset) =>
        topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal)
            ? _exchangeAccepts?.Invoke(topic, offset) ?? false
            // Put straight into a queue: that queue knows it from its own journal.
            : !topic.StartsWith(ExchangeRegistry.QueuePrefix, StringComparison.Ordinal) && RoutingRule.AnyMatches(Rules, topic);

    public IReadOnlyList<RoutingRule> Rules
    {
        get => _portable is null ? _rules : _owner!.PortableRules(Name);
        private init => _rules = value;
    }

    private readonly IReadOnlyList<RoutingRule> _rules = [];

    public QueueOptions Options => _portable is null ? _options : new QueueOptions
    {
        MaxDeliveries = _portable.MaxDeliveries,
        DefaultLeaseDuration = TimeSpan.FromMilliseconds(_portable.LeaseMs),
        MessageTtl = _portable.TtlMs is { } ttl ? TimeSpan.FromMilliseconds(ttl) : null,
        MaxLength = _portable.MaxLength,
        RejectWhenFull = _portable.RejectWhenFull,
        DeadLetterTopic = _portable.DeadLetterTopic,
        ClientData = _portable.ClientData,
    };

    private QueueOptions _options = new();

    internal static void Validate(QueueOptions options)
    {
        if (options.MaxLength is < 1) throw new ArgumentOutOfRangeException(nameof(options), "MaxLength is at least 1.");
        if (options.RejectWhenFull && options.MaxLength is null) throw new ArgumentException("RejectWhenFull needs a MaxLength.", nameof(options));
    }

    /// <summary>Takes the new options and applies the length limit at once. Not for a queue of a mixed cluster.</summary>
    internal void ChangeOptions(QueueOptions options)
    {
        Validate(options);
        lock (_gate)
        {
            ThrowIfDisposed();
            _options = options;
            TrimUnlocked();
        }

        Announce();
    }

    /// <summary>Leases up to <paramref name="maxCount"/> messages. Expired leases and due delayed messages are handled first.</summary>
    public IReadOnlyList<Lease> Dequeue(int maxCount, TimeSpan? leaseDuration = null)
    {
        try
        {
            return DequeueCore(maxCount, leaseDuration);
        }
        finally
        {
            Announce();
        }
    }

    /// <summary>Like <see cref="Dequeue"/>, but waits up to <paramref name="wait"/> for a message (long polling).</summary>
    public async Task<IReadOnlyList<Lease>> DequeueAsync(int maxCount, TimeSpan wait, TimeSpan? leaseDuration = null, CancellationToken ct = default)
    {
        // Only the leader of a cluster hands out messages: elsewhere there is nothing to wait for.
        if (_owner?.Cluster is { Role: not Replication.RaftRole.Leader }) return Dequeue(maxCount, leaseDuration);
        var until = Environment.TickCount64 + (long)wait.TotalMilliseconds;
        while (true)
        {
            if (HasDue())
            {
                // What is due may not be for this queue: then keep waiting.
                var leases = Dequeue(maxCount, leaseDuration);
                if (leases.Count > 0 || Environment.TickCount64 >= until) return leases;
            }
            else if (Environment.TickCount64 >= until)
            {
                return [];
            }

            await Task.Delay(10, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// True when asking for messages could change something: one waits, was published, came due or lost its lease.
    /// In a cluster every dequeue is an entry of the replicated log, so ask this first.
    /// </summary>
    public bool HasDue()
    {
        if (_portable is not null) lock (_owner!.PortableGate) return _portable.HasDue(_clockMs());
        lock (_gate)
        {
            var now = _clockMs();
            return _ready.Count > 0 || _cursor < _log.NextOffset
                || _delayed.Values.Any(at => at <= now) || _inFlight.Values.Any(l => l.ExpiresAtMs <= now);
        }
    }

    /// <summary>Tells subscribers about dead-letter publications, outside the lock.</summary>
    private void Announce()
    {
        while (_announce.TryDequeue(out var message))
        {
            _owner?.RaisePublished(message);
        }
    }

    private IReadOnlyList<Lease> DequeueCore(int maxCount, TimeSpan? leaseDuration)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var duration = leaseDuration ?? Options.DefaultLeaseDuration;
        if (_owner?.Replicator is not null)
        {
            return _owner.Replicate<IReadOnlyList<Lease>>("queue.dequeue", Name, MacbethBroker.Number(maxCount),
                leaseDuration is null ? null : MacbethBroker.Number(leaseDuration.Value.Ticks));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            var now = _clockMs();
            ReclaimExpiredUnlocked(now);
            PromoteDelayedUnlocked(now);
            TrimUnlocked();

            var leases = new List<Lease>();
            while (leases.Count < maxCount)
            {
                if (_ready.Count == 0 && !ScanUnlocked())
                {
                    break;
                }

                var offset = _ready.Dequeue();
                var record = ReadRecordUnlocked(offset);
                if (record is null || (!_priorities.ContainsKey(offset) && !Takes(record.Envelope.Topic, offset)))
                {
                    MarkDoneUnlocked(offset);
                    continue;
                }

                if (Options.MessageTtl is { } ttl && now - record.Envelope.TimestampMs > (long)ttl.TotalMilliseconds)
                {
                    DeadLetterUnlocked(record);
                    continue;
                }

                var attempt = (_attempts.TryGetValue(offset, out var previous) ? previous : 0) + 1;
                if (attempt > Options.MaxDeliveries)
                {
                    DeadLetterUnlocked(record);
                    continue;
                }

                // Every node of a cluster must make the same token.
                var token = Replicating.Nonce is { } nonce && Replicating.Applying
                    ? string.Create(CultureInfo.InvariantCulture, $"{nonce}-{offset:x}")
                    : Guid.NewGuid().ToString("N");
                var expires = now + (long)duration.TotalMilliseconds;
                AppendJournalUnlocked($"L {offset} {attempt}");
                _attempts[offset] = attempt;

                var lease = new Lease(token, offset, Presented(record), expires, attempt);
                _inFlight[offset] = lease;
                _tokens[token] = offset;
                leases.Add(lease);
            }

            return leases;
        }
    }

    /// <summary>Acknowledges a lease. Returns false when the token is unknown (expired, already acknowledged, or invalid).</summary>
    /// <summary>
    /// Appends a message to the queue's log and makes it ready at the given priority (0 lowest, 9 highest).
    /// Higher priorities are dequeued first; equal priorities keep arrival order. The priority is written to the
    /// journal and survives a restart. A crash between the log append and the journal line leaves priority 0.
    /// </summary>
    public long EnqueueWithPriority(MessageEnvelope envelope, int priority)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (_owner?.Replicator is not null)
        {
            return _owner.Replicate<long>("queue.enqueue", [Name, MacbethBroker.Number(priority), .. MacbethBroker.Arguments(envelope)]);
        }

        long added;
        lock (_gate)
        {
            ThrowIfDisposed();
            if (Options is { RejectWhenFull: true, MaxLength: { } max })
            {
                ScanUnlocked(toTheEnd: true); // what was published to it and not read yet counts
                if (_ready.Count >= max) throw new QueueFullException(Name);
            }

            var offset = _log.Append(envelope with { Topic = $"{ExchangeRegistry.QueuePrefix}{Name}/{envelope.Topic}" });
            var clamped = Math.Clamp(priority, 0, 9);
            // Journal before applying: after a restart this line is what says that the message is in this queue
            // (the rules may not take its topic), and at which priority.
            AppendJournalUnlocked($"P {offset} {clamped}");

            _preQueued.Add(offset);
            _priorities[offset] = clamped;
            _ready.Enqueue(offset, clamped);
            added = offset;
            TrimUnlocked();
        }

        Announce();
        return added;
    }

    public bool Ack(string token)
    {
        if (_owner?.Replicator is not null)
        {
            return _owner.Replicate<bool>("queue.ack", Name, token);
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_tokens.TryGetValue(token, out var offset))
            {
                return false;
            }

            _tokens.Remove(token);
            _inFlight.Remove(offset);
            _ready.Forget(offset);
            MarkDoneUnlocked(offset);
            return true;
        }
    }

    /// <summary>
    /// Rejects a lease. With a positive <paramref name="delay"/> the message becomes ready again after the delay.
    /// Returns false when the token is unknown.
    /// </summary>
    public bool Nack(string token, TimeSpan delay = default)
    {
        try
        {
            return NackCore(token, delay);
        }
        finally
        {
            Announce();
        }
    }

    private bool NackCore(string token, TimeSpan delay)
    {
        if (_owner?.Replicator is not null)
        {
            return _owner.Replicate<bool>("queue.nack", Name, token, MacbethBroker.Number(delay.Ticks));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_tokens.TryGetValue(token, out var offset))
            {
                return false;
            }

            _tokens.Remove(token);
            _inFlight.Remove(offset);

            var attempts = _attempts.TryGetValue(offset, out var count) ? count : 0;
            if (attempts >= Options.MaxDeliveries)
            {
                var record = ReadRecordUnlocked(offset);
                if (record is not null)
                {
                    DeadLetterUnlocked(record);
                }
                else
                {
                    MarkDoneUnlocked(offset);
                }

                return true;
            }

            if (delay > TimeSpan.Zero)
            {
                var readyAt = _clockMs() + (long)delay.TotalMilliseconds;
                AppendJournalUnlocked($"N {offset} {readyAt}");
                _delayed[offset] = readyAt;
            }
            else
            {
                _ready.EnqueueFront(offset);
            }

            AdvanceWatermarkUnlocked();
            return true;
        }
    }

    /// <summary>Returns expired leases to the ready set. Returns how many were reclaimed.</summary>
    public int ReclaimExpired()
    {
        if (_portable is not null)
        {
            ExpireDue();
            return 0;
        }

        if (_owner?.Cluster is not null)
        {
            return 0; // done by the next dequeue, at the same time on every node
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            return ReclaimExpiredUnlocked(_clockMs());
        }
    }

    /// <summary>
    /// Looks at everything published so far, so that <see cref="Stats"/> counts it. In a cluster only the leader can ask
    /// for it (elsewhere it does nothing).
    /// </summary>
    public void CatchUp()
    {
        if (_portable is not null) return;
        if (_owner?.Replicator is { } cluster)
        {
            // Every node must look at the same records at the same point of the replicated log.
            bool behind;
            lock (_gate) behind = _cursor < _log.NextOffset;
            if (behind && cluster.Role == Replication.RaftRole.Leader) _owner.Replicate<bool>("queue.catchup", Name);
            return;
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            ScanUnlocked(toTheEnd: true);
        }
    }

    /// <summary>Refuses a leased message for good: it moves to the dead letters at once.</summary>
    public bool Reject(string token)
    {
        if (_owner?.Replicator is not null) return _owner.Replicate<bool>("queue.reject", Name, token);
        try
        {
            lock (_gate)
            {
                ThrowIfDisposed();
                if (!_tokens.TryGetValue(token, out var offset)) return false;
                _tokens.Remove(token);
                _inFlight.Remove(offset);
                if (ReadRecordUnlocked(offset) is { } record) DeadLetterUnlocked(record);
                else MarkDoneUnlocked(offset);
                return true;
            }
        }
        finally
        {
            Announce();
        }
    }

    /// <summary>Removes the messages that wait, ready or delayed. Leased ones stay. Returns how many went.</summary>
    public int Purge()
    {
        if (_owner?.Replicator is not null) return _owner.Replicate<int>("queue.purge", Name);
        lock (_gate)
        {
            ThrowIfDisposed();
            ScanUnlocked(toTheEnd: true);
            var waiting = _ready.Concat(_delayed.Keys).ToList();
            foreach (var offset in waiting)
            {
                _ready.Remove(offset);
                _delayed.Remove(offset);
                MarkDoneUnlocked(offset);
            }

            return waiting.Count;
        }
    }

    /// <summary>
    /// Does what is otherwise done when a consumer asks: takes back expired leases, makes due messages ready and
    /// dead-letters those past their TTL. For a queue that nobody reads.
    /// </summary>
    public void ExpireDue()
    {
        if (_portable is not null)
        {
            bool due;
            lock (_owner!.PortableGate) due = _portable.ExpiryDue(_clockMs());
            if (due && _owner.Replicator is { Role: Replication.RaftRole.Leader }) _owner.Replicate<bool>("queue.expire", Name);
            return;
        }

        if (_owner?.Replicator is { } cluster)
        {
            if (cluster.Role == Replication.RaftRole.Leader && AnythingExpired()) _owner.Replicate<bool>("queue.expire", Name);
            return;
        }

        try
        {
            lock (_gate)
            {
                ThrowIfDisposed();
                var now = _clockMs();
                ReclaimExpiredUnlocked(now);
                PromoteDelayedUnlocked(now);
                ScanUnlocked(toTheEnd: true);
                TrimUnlocked();
                if (Options.MessageTtl is not { } ttl) return;
                foreach (var offset in _ready.Order().ToList())
                {
                    if (ReadRecordUnlocked(offset) is not { } record || now - record.Envelope.TimestampMs <= (long)ttl.TotalMilliseconds) continue;
                    _ready.Remove(offset);
                    DeadLetterUnlocked(record);
                }
            }
        }
        finally
        {
            Announce();
        }
    }

    private bool AnythingExpired()
    {
        lock (_gate)
        {
            var now = _clockMs();
            return _cursor < _log.NextOffset || _delayed.Values.Any(at => at <= now) || _inFlight.Values.Any(l => l.ExpiresAtMs <= now)
                || (Options.MessageTtl is { } ttl && _ready.Any(offset => ReadRecordUnlocked(offset) is { } r && now - r.Envelope.TimestampMs > (long)ttl.TotalMilliseconds));
        }
    }

    /// <summary>
    /// Gives back what is held on a lease longer than 30 days: leases kept by connections, when the node that had
    /// the connections is gone. Returns how many.
    /// </summary>
    public int ReleaseHeld()
    {
        if (_owner?.Replicator is not null) return _owner.Replicate<int>("queue.release", Name);
        lock (_gate)
        {
            ThrowIfDisposed();
            var limit = _clockMs() + (long)TimeSpan.FromDays(30).TotalMilliseconds;
            var held = _inFlight.Values.Where(l => l.ExpiresAtMs > limit).OrderByDescending(l => l.Offset).ToList();
            foreach (var lease in held)
            {
                _inFlight.Remove(lease.Offset);
                _tokens.Remove(lease.Token);
                _ready.EnqueueFront(lease.Offset);
            }

            return held.Count;
        }
    }

    /// <summary>The priority a dead letter had, by its offset in the dead-letter log.</summary>
    internal int DeadPriority(long deadLetterOffset)
    {
        lock (_gate) return _deadPriorities.GetValueOrDefault(deadLetterOffset);
    }

    public QueueStats Stats()
    {
        if (_portable is not null) lock (_owner!.PortableGate) return new QueueStats(0, 0, _portable.Ready, _portable.Leased, _portable.Delayed, 0);
        lock (_gate)
        {
            return new QueueStats(_watermark, _cursor, _ready.Count, _inFlight.Count, _delayed.Count, _done.Count);
        }
    }

    public void Dispose()
    {
        if (_portable is not null) return;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _journal.Dispose();
        }
    }

    /// <summary>
    /// Scans the log forward until at least one message is ready or the end of the log is reached.
    /// Returns false when there is nothing new to read. Non-matching records are marked done as they are skipped.
    /// </summary>
    private bool ScanUnlocked(bool toTheEnd = false)
    {
        while (true)
        {
            var batch = _log.Read(_cursor, ScanBatchSize);
            if (batch.Count == 0)
            {
                return _ready.Count > 0;
            }

            foreach (var record in batch)
            {
                _cursor = record.Offset + 1;
                if (_preQueued.Remove(record.Offset) || _done.Contains(record.Offset))
                {
                    continue; // already queued by EnqueueWithPriority, or finished before the scan got here
                }

                if (Takes(record.Envelope.Topic, record.Offset))
                {
                    // An exchange publish with a priority: remembered like that of a message put straight in.
                    if (ExchangeRegistry.PriorityOf(record.Envelope.Topic) is > 0 and var carried)
                    {
                        _priorities[record.Offset] = carried;
                        AppendJournalUnlocked($"P {record.Offset} {carried}");
                    }

                    _ready.Enqueue(record.Offset, _priorities.GetValueOrDefault(record.Offset));
                }
                else
                {
                    _done.Add(record.Offset);
                    AppendJournalUnlocked($"D {record.Offset}");
                }
            }

            AppendJournalUnlocked($"C {_cursor}");
            AdvanceWatermarkUnlocked();

            if (_ready.Count > 0 && !toTheEnd)
            {
                return true;
            }
        }
    }

    /// <summary>With a maximum length, dead-letters what is beyond it.</summary>
    private void TrimUnlocked()
    {
        if (Options.RejectWhenFull || Options.MaxLength is not { } max) return;
        ScanUnlocked(toTheEnd: true);
        foreach (var offset in _ready.RemoveOldestLowest(_ready.Count - max))
        {
            if (ReadRecordUnlocked(offset) is { } record) DeadLetterUnlocked(record);
            else MarkDoneUnlocked(offset);
        }
    }

    private int ReclaimExpiredUnlocked(long now)
    {
        // Latest first, as each goes to the front.
        var expired = _inFlight.Values.Where(l => l.ExpiresAtMs <= now).OrderByDescending(l => l.Offset).ToList();
        foreach (var lease in expired)
        {
            _inFlight.Remove(lease.Offset);
            _tokens.Remove(lease.Token);
            _ready.EnqueueFront(lease.Offset);
        }

        return expired.Count;
    }

    private void PromoteDelayedUnlocked(long now)
    {
        var due = _delayed.Where(kv => kv.Value <= now).Select(kv => kv.Key).Order().ToList();
        foreach (var offset in due)
        {
            _delayed.Remove(offset);
            _ready.Enqueue(offset);
        }
    }

    private void DeadLetterUnlocked(LogRecord record)
    {
        if (_deadLetterLog?.Append(Presented(record)) is { } dead && _priorities.GetValueOrDefault(record.Offset) is > 0 and var priority)
        {
            // Kept so that a replay gives the message the priority it had.
            AppendJournalUnlocked($"K {dead} {priority}");
            _deadPriorities[dead] = priority;
        }

        if (Options.DeadLetterTopic is { Length: > 0 } dlx)
        {
            var copy = new MessageEnvelope(dlx, record.Envelope.Payload, record.Envelope.TimestampMs, record.Envelope.Key);
            _log.Append(copy);
            _announce.Enqueue(copy);
        }
        MarkDoneUnlocked(record.Offset);
    }

    private void MarkDoneUnlocked(long offset)
    {
        _done.Add(offset);
        _attempts.Remove(offset);
        _priorities.Remove(offset);
        _ready.Forget(offset);
        AppendJournalUnlocked($"D {offset}");
        AdvanceWatermarkUnlocked();
    }

    /// <summary>
    /// Watermark = lowest offset that is still outstanding (ready, in flight or delayed), or the cursor if none.
    /// Completed offsets below the watermark are pruned from memory.
    /// </summary>
    private void AdvanceWatermarkUnlocked()
    {
        if (RecomputeWatermarkUnlocked())
        {
            AppendJournalUnlocked($"W {_watermark}");
        }
    }

    /// <summary>Recomputes the watermark without journaling. Returns true when it changed.</summary>
    private bool RecomputeWatermarkUnlocked()
    {
        var min = _cursor;
        foreach (var offset in _ready)
        {
            min = Math.Min(min, offset);
        }

        foreach (var offset in _inFlight.Keys)
        {
            min = Math.Min(min, offset);
        }

        foreach (var offset in _delayed.Keys)
        {
            min = Math.Min(min, offset);
        }

        if (min == _watermark)
        {
            return false;
        }

        _watermark = min;
        _done.RemoveWhere(o => o < _watermark);
        return true;
    }

    /// <summary>The first offset of the log this queue may still read: what waits, is leased or delayed, or is unread.</summary>
    internal long LowestNeeded()
    {
        if (_portable is not null) return long.MaxValue; // it keeps its own copies
        lock (_gate)
        {
            // Read to the end, so that records of other topics do not count as unread.
            ScanUnlocked(toTheEnd: true);
            return _ready.InOrder().Select(r => r.Offset).Concat(_inFlight.Keys).Concat(_delayed.Keys).Append(_cursor).Min();
        }
    }

    private LogRecord? ReadRecordUnlocked(long offset)
    {
        var batch = _log.Read(offset, 1);
        return batch.Count == 1 && batch[0].Offset == offset ? batch[0] : null;
    }

    private void AppendJournalUnlocked(string line)
    {
        // In a cluster the replicated log and its snapshots are the journal: this one would only grow.
        if (_owner?.Replicated == true) return;
        var bytes = System.Text.Encoding.ASCII.GetBytes(line + "\n");
        _journal.Write(bytes, 0, bytes.Length);
        _journal.Flush(flushToDisk: true);
    }

    /// <summary>Retention removed the records below <paramref name="start"/>: their messages and leases are gone.</summary>
    internal void Expire(long start)
    {
        if (_portable is not null) return;
        lock (_gate)
        {
            var gone = _ready.InOrder().Select(r => r.Offset).Concat(_inFlight.Keys).Concat(_delayed.Keys).Where(o => o < start).Distinct().ToList();
            _ready.RemoveBelow(start);
            foreach (var offset in gone)
            {
                if (_inFlight.Remove(offset, out var lease)) _tokens.Remove(lease.Token);
                _delayed.Remove(offset);
                MarkDoneUnlocked(offset);
            }

            _preQueued.RemoveWhere(o => o < start);
            if (_cursor < start)
            {
                _cursor = start;
                AppendJournalUnlocked($"C {_cursor}");
            }

            AdvanceWatermarkUnlocked();
        }
    }

    // ---- conversion to a portable queue ----

    /// <summary>
    /// The same queue in the form both implementations share: every message keeps its state, its lease token and its
    /// attempts. <paramref name="dead"/> are the dead letters not put back yet. Called while applying the same log entry
    /// on every node.
    /// </summary>
    internal PortableQueue ToPortable(IReadOnlyList<LogRecord> dead)
    {
        lock (_gate)
        {
            ScanUnlocked(toTheEnd: true);
            var queue = new PortableQueue(Options.MaxDeliveries, (long)Options.DefaultLeaseDuration.TotalMilliseconds)
            {
                TtlMs = Options.MessageTtl is { } ttl ? (long)ttl.TotalMilliseconds : null,
                MaxLength = Options.MaxLength,
                DeadLetterTopic = Options.DeadLetterTopic is { Length: > 0 } topic ? topic : null,
                ClientData = Options.ClientData,
            };

            PortableQueue.Message? Copy(long offset, int priority)
            {
                if (ReadRecordUnlocked(offset) is not { } record) return null; // removed by retention
                var envelope = Presented(record);
                return new PortableQueue.Message((ulong)offset, envelope.Topic, envelope.Payload.ToArray(), priority, envelope.Key, envelope.TimestampMs);
            }

            foreach (var (offset, priority) in _ready.InOrder())
            {
                if (Copy(offset, priority) is { } message) queue.RestoreReady(message, _attempts.GetValueOrDefault(offset));
            }

            foreach (var (offset, at) in _delayed.OrderBy(d => d.Value).ThenBy(d => d.Key))
            {
                if (Copy(offset, _priorities.GetValueOrDefault(offset)) is { } message) queue.RestoreDelayed(message, at, _attempts.GetValueOrDefault(offset));
            }

            foreach (var lease in _inFlight.Values.OrderBy(l => l.Offset))
            {
                if (Copy(lease.Offset, _priorities.GetValueOrDefault(lease.Offset)) is { } message)
                {
                    queue.RestoreLeased(message, lease.Token, lease.Attempt, lease.ExpiresAtMs);
                }
            }

            // Dead letters get numbers of their own, after those of the main log.
            var next = (ulong)_log.NextOffset;
            foreach (var record in dead)
            {
                var envelope = record.Envelope;
                queue.RestoreDead(new PortableQueue.Message(next++, envelope.Topic, envelope.Payload.ToArray(),
                    _deadPriorities.GetValueOrDefault(record.Offset), envelope.Key, envelope.TimestampMs));
            }

            // Tokens made from now on cannot be taken for those given out before.
            queue.Continue(next, 1UL << 40);
            return queue;
        }
    }

    // ---- snapshots of a replica ----

    internal void Export(List<string> lines)
    {
        lock (_gate)
        {
            void Add(FormattableString line) => lines.Add(FormattableString.Invariant(line));
            Add($"NC {Name} {_cursor} {_watermark}");
            foreach (var (offset, priority) in _ready.InOrder()) Add($"NR {Name} {offset} {priority}");
            foreach (var (offset, priority) in _ready.Priorities.OrderBy(p => p.Key)) Add($"NP {Name} {offset} {priority}");
            foreach (var (offset, priority) in _priorities.OrderBy(p => p.Key)) Add($"NJ {Name} {offset} {priority}");
            foreach (var offset in _preQueued.Order()) Add($"NU {Name} {offset}");
            foreach (var (offset, priority) in _deadPriorities.OrderBy(p => p.Key)) Add($"NK {Name} {offset} {priority}");
            foreach (var lease in _inFlight.Values.OrderBy(l => l.Offset)) Add($"NF {Name} {lease.Offset} {lease.Token} {lease.ExpiresAtMs} {lease.Attempt}");
            foreach (var (offset, at) in _delayed.OrderBy(d => d.Key)) Add($"NY {Name} {offset} {at}");
            foreach (var (offset, attempts) in _attempts.OrderBy(a => a.Key)) Add($"NA {Name} {offset} {attempts}");
            foreach (var offset in _done.Order()) Add($"ND {Name} {offset}");
        }
    }

    /// <summary>Puts back one line of <see cref="Export"/>, in the same order, into a new queue.</summary>
    internal void Import(string[] f)
    {
        static long Number(string text) => long.Parse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        lock (_gate)
        {
            var offset = Number(f[2]);
            switch (f[0])
            {
                case "NC":
                    (_cursor, _watermark) = (offset, Number(f[3]));
                    break;
                case "NR":
                    _ready.Enqueue(offset, (int)Number(f[3]));
                    break;
                case "NP":
                    _ready.Remember(offset, (int)Number(f[3]));
                    break;
                case "NJ":
                    _priorities[offset] = (int)Number(f[3]);
                    break;
                case "NU":
                    _preQueued.Add(offset);
                    break;
                case "NK":
                    _deadPriorities[offset] = (int)Number(f[3]);
                    break;
                case "NF":
                    var record = ReadRecordUnlocked(offset) ?? throw new InvalidDataException("A leased message is not in the log.");
                    _inFlight[offset] = new Lease(f[3], offset, Presented(record), Number(f[4]), (int)Number(f[5]));
                    _tokens[f[3]] = offset;
                    break;
                case "NY":
                    _delayed[offset] = Number(f[3]);
                    break;
                case "NA":
                    _attempts[offset] = (int)Number(f[3]);
                    break;
                case "ND":
                    _done.Add(offset);
                    break;
                default:
                    throw new InvalidDataException("Bad snapshot.");
            }
        }
    }

    /// <summary>A consumer sees the routing key or the topic it was given, not the internal one.</summary>
    private static MessageEnvelope Presented(LogRecord record) =>
        ExchangeRegistry.IsReserved(record.Envelope.Topic)
            ? record.Envelope with { Topic = record.Envelope.Topic[(record.Envelope.Topic.IndexOf('/', ExchangeRegistry.TopicPrefix.Length) + 1)..] }
            : record.Envelope;

    /// <summary>Rebuilds state from the journal. Malformed lines (for example a torn last line) are ignored.</summary>
    private void Replay()
    {
        if (!File.Exists(_journalPath))
        {
            return;
        }

        var readyAt = new Dictionary<long, long>();
        foreach (var raw in File.ReadLines(_journalPath))
        {
            var parts = raw.Split(' ');
            if (parts.Length < 2 || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            {
                continue;
            }

            switch (parts[0])
            {
                case "C":
                    _cursor = value;
                    break;
                case "W":
                    _watermark = value;
                    break;
                case "D":
                    _done.Add(value);
                    _attempts.Remove(value);
                    _delayed.Remove(value);
                    _priorities.Remove(value);
                    break;
                case "L" when parts.Length >= 3 && int.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out var attempt):
                    _attempts[value] = attempt;
                    break;
                case "N" when parts.Length >= 3 && long.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out var at):
                    readyAt[value] = at;
                    break;
                case "P" when parts.Length >= 3 && int.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out var prio):
                    _priorities[value] = Math.Clamp(prio, 0, 9);
                    break;
                case "K" when parts.Length >= 3 && int.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out var dead):
                    _deadPriorities[value] = Math.Clamp(dead, 0, 9);
                    break;
            }
        }

        // Rebuild outstanding messages: everything in [watermark, cursor) that is not done.
        // Delayed messages keep their readyAt; everything else becomes ready (including leases that were in flight).
        var offset = _watermark;
        while (offset < _cursor)
        {
            var batch = _log.Read(offset, ScanBatchSize);
            if (batch.Count == 0)
            {
                break;
            }

            foreach (var record in batch)
            {
                if (record.Offset >= _cursor)
                {
                    break;
                }

                offset = record.Offset + 1;
                if (_done.Contains(record.Offset))
                {
                    continue;
                }

                if (readyAt.TryGetValue(record.Offset, out var at))
                {
                    _delayed[record.Offset] = at;
                }
                else
                {
                    _ready.Enqueue(record.Offset, _priorities.GetValueOrDefault(record.Offset));
                }
            }
        }

        // Put in this queue directly and not reached by the scan yet: the rules alone would not bring them back.
        foreach (var (queued, priority) in _priorities.Where(p => p.Key >= _cursor && p.Key >= _log.EarliestOffset).OrderBy(p => p.Key))
        {
            if (_done.Contains(queued)) continue;
            _preQueued.Add(queued);
            if (readyAt.TryGetValue(queued, out var at)) _delayed[queued] = at;
            else _ready.Enqueue(queued, priority);
        }

        RecomputeWatermarkUnlocked();
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);

    /// <summary>Ready offsets ordered by priority (highest first), then by arrival. Priorities are remembered per offset until acknowledged.</summary>
    private sealed class ReadyQueue : IEnumerable<long>
    {
        private readonly PriorityQueue<long, (int Rank, long Seq)> _heap = new();
        private readonly Dictionary<long, int> _priority = new();
        private long _seq;

        public int Count => _heap.Count;

        public void Enqueue(long offset) => Enqueue(offset, _priority.GetValueOrDefault(offset));

        public void Enqueue(long offset, int priority)
        {
            var clamped = Math.Clamp(priority, 0, 9);
            _priority[offset] = clamped;
            _heap.Enqueue(offset, (-clamped, _seq++));
        }

        private long _front;

        /// <summary>A message given back: the next one of its priority.</summary>
        public void EnqueueFront(long offset) => _heap.Enqueue(offset, (-_priority.GetValueOrDefault(offset), --_front));

        public long Dequeue() => _heap.Dequeue();

        public void Remove(long offset) => _heap.Remove(offset, out _, out _);

        /// <summary>Takes out up to <paramref name="count"/> offsets: lowest priority first, oldest first within one.</summary>
        public List<long> RemoveOldestLowest(int count)
        {
            if (count <= 0) return [];
            var items = _heap.UnorderedItems.OrderByDescending(i => i.Priority.Rank).ThenBy(i => i.Element).ToList();
            _heap.Clear();
            _heap.EnqueueRange(items.Skip(count));
            return [.. items.Take(count).Select(i => i.Element)];
        }

        /// <summary>The ready offsets as they would come out, with the priority each was queued at.</summary>
        public IEnumerable<(long Offset, int Priority)> InOrder() =>
            _heap.UnorderedItems.OrderBy(i => i.Priority).Select(i => (i.Element, -i.Priority.Rank));

        /// <summary>Priorities kept for offsets until they are acknowledged.</summary>
        public IReadOnlyDictionary<long, int> Priorities => _priority;

        public void Remember(long offset, int priority) => _priority[offset] = priority;

        public void RemoveBelow(long start)
        {
            var kept = _heap.UnorderedItems.Where(i => i.Element >= start).ToList();
            _heap.Clear();
            _heap.EnqueueRange(kept);
            foreach (var offset in _priority.Keys.Where(o => o < start).ToList()) _priority.Remove(offset);
        }

        public void Forget(long offset) => _priority.Remove(offset);

        public IEnumerator<long> GetEnumerator() => _heap.UnorderedItems.Select(item => item.Element).GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
