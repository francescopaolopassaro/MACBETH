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

    private readonly PartitionLog _log;
    private readonly PartitionLog? _deadLetterLog;
    private readonly string _journalPath;
    private readonly Func<long> _clockMs;
    private readonly object _gate = new();

    private readonly Queue<long> _ready = new();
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
        Func<long>? clockMs = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _deadLetterLog = deadLetterLog;
        Options = options ?? new QueueOptions();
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

    public IReadOnlyList<RoutingRule> Rules { get; }

    public QueueOptions Options { get; }

    /// <summary>Leases up to <paramref name="maxCount"/> messages. Expired leases and due delayed messages are handled first.</summary>
    public IReadOnlyList<Lease> Dequeue(int maxCount, TimeSpan? leaseDuration = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var duration = leaseDuration ?? Options.DefaultLeaseDuration;

        lock (_gate)
        {
            ThrowIfDisposed();
            var now = _clockMs();
            ReclaimExpiredUnlocked(now);
            PromoteDelayedUnlocked(now);

            var leases = new List<Lease>();
            while (leases.Count < maxCount)
            {
                if (_ready.Count == 0 && !ScanUnlocked())
                {
                    break;
                }

                var offset = _ready.Dequeue();
                var record = ReadRecordUnlocked(offset);
                if (record is null || !RoutingRule.AnyMatches(Rules, record.Envelope.Topic))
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

                var token = Guid.NewGuid().ToString("N");
                var expires = now + (long)duration.TotalMilliseconds;
                AppendJournalUnlocked($"L {offset} {attempt}");
                _attempts[offset] = attempt;

                var lease = new Lease(token, offset, record.Envelope, expires, attempt);
                _inFlight[offset] = lease;
                _tokens[token] = offset;
                leases.Add(lease);
            }

            return leases;
        }
    }

    /// <summary>Acknowledges a lease. Returns false when the token is unknown (expired, already acknowledged, or invalid).</summary>
    public bool Ack(string token)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_tokens.TryGetValue(token, out var offset))
            {
                return false;
            }

            _tokens.Remove(token);
            _inFlight.Remove(offset);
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
    private bool ScanUnlocked()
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
                if (RoutingRule.AnyMatches(Rules, record.Envelope.Topic))
                {
                    _ready.Enqueue(record.Offset);
                }
                else
                {
                    _done.Add(record.Offset);
                    AppendJournalUnlocked($"D {record.Offset}");
                }
            }

            AppendJournalUnlocked($"C {_cursor}");
            AdvanceWatermarkUnlocked();

            if (_ready.Count > 0)
            {
                return true;
            }
        }
    }

    private int ReclaimExpiredUnlocked(long now)
    {
        var expired = _inFlight.Values.Where(l => l.ExpiresAtMs <= now).ToList();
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
        var due = _delayed.Where(kv => kv.Value <= now).Select(kv => kv.Key).ToList();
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
            _log.Append(new MessageEnvelope(dlx, record.Envelope.Payload, record.Envelope.TimestampMs, record.Envelope.Key));
        }
        MarkDoneUnlocked(record.Offset);
    }

    private void MarkDoneUnlocked(long offset)
    {
        _done.Add(offset);
        _attempts.Remove(offset);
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
        var bytes = System.Text.Encoding.ASCII.GetBytes(line + "\n");
        _journal.Write(bytes, 0, bytes.Length);
        _journal.Flush(flushToDisk: true);
    }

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
                    _ready.Enqueue(record.Offset);
                }
            }
        }

        RecomputeWatermarkUnlocked();
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);
}
