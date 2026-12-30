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
    /// Dead-letter exchange: when set, each dead-lettered message is also published to this topic in the main log,
    /// so a routing rule can send it to another queue (for example a "failed" queue). Null disables it.
    /// </summary>
    public string? DeadLetterTopic { get; init; }
}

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
    private readonly Dictionary<long, int> _priorities = new(); // from the journal ('P' lines); 0 when absent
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
        Options = options ?? new QueueOptions();
        if (Options.MaxLength is < 1) throw new ArgumentOutOfRangeException(nameof(options), "MaxLength is at least 1.");
        Name = name;
        Rules = rules ?? [];
        _clockMs = clockMs ?? (() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

        Directory.CreateDirectory(stateDirectory);
        _journalPath = Path.Combine(stateDirectory, "queue.journal");

        _cursor = _log.EarliestOffset;
        _watermark = _cursor;
        Replay();

        _journal = new FileStream(_journalPath, FileMode.Append, FileAccess.Write, FileShare.Read);
    }

    public string Name { get; }

    /// <summary>Records published to an exchange are taken through bindings only; all the others through the queue rules.</summary>
    private bool Takes(string topic, long offset) =>
        topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal)
            ? _exchangeAccepts?.Invoke(topic, offset) ?? false
            : RoutingRule.AnyMatches(Rules, topic);

    public IReadOnlyList<RoutingRule> Rules { get; }

    public QueueOptions Options { get; }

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

    private bool HasDue()
    {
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
                if (record is null || !Takes(record.Envelope.Topic, offset))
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

        lock (_gate)
        {
            ThrowIfDisposed();
            var offset = _log.Append(envelope);
            var clamped = Math.Clamp(priority, 0, 9);
            if (clamped != 0)
            {
                // Journal before applying, so a restart keeps the priority. Priority 0 needs no line (it is the default).
                AppendJournalUnlocked($"P {offset} {clamped}");
            }

            _preQueued.Add(offset);
            _ready.Enqueue(offset, clamped);
            return offset;
        }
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
                _ready.Enqueue(offset);
            }

            AdvanceWatermarkUnlocked();
            return true;
        }
    }

    /// <summary>Returns expired leases to the ready set. Returns how many were reclaimed.</summary>
    public int ReclaimExpired()
    {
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

    public QueueStats Stats()
    {
        lock (_gate)
        {
            return new QueueStats(_watermark, _cursor, _ready.Count, _inFlight.Count, _delayed.Count, _done.Count);
        }
    }

    public void Dispose()
    {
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
                if (_preQueued.Remove(record.Offset))
                {
                    continue; // already queued with a priority by EnqueueWithPriority
                }

                if (Takes(record.Envelope.Topic, record.Offset))
                {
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
        if (Options.MaxLength is not { } max) return;
        ScanUnlocked(toTheEnd: true);
        foreach (var offset in _ready.RemoveOldestLowest(_ready.Count - max))
        {
            if (ReadRecordUnlocked(offset) is { } record) DeadLetterUnlocked(record);
            else MarkDoneUnlocked(offset);
        }
    }

    private int ReclaimExpiredUnlocked(long now)
    {
        var expired = _inFlight.Values.Where(l => l.ExpiresAtMs <= now).OrderBy(l => l.Offset).ToList();
        foreach (var lease in expired)
        {
            _inFlight.Remove(lease.Offset);
            _tokens.Remove(lease.Token);
            _ready.Enqueue(lease.Offset);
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
        _deadLetterLog?.Append(record.Envelope);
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

    /// <summary>A consumer of an exchange message sees the routing key, not the internal topic.</summary>
    private static MessageEnvelope Presented(LogRecord record) =>
        record.Envelope.Topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal)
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

        public long Dequeue() => _heap.Dequeue();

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
