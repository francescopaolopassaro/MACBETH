using System.Globalization;
using System.Text.RegularExpressions;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>A batch returned by <see cref="StreamEngine.Read"/>. Commit <see cref="NextOffset"/> to advance the group.</summary>
public sealed record StreamBatch(IReadOnlyList<LogRecord> Records, long NextOffset);

/// <summary>
/// Kafka-style stream semantics over a partition log.
/// Reading never mutates the log. Each consumer group owns a committed offset that is persisted atomically.
/// </summary>
public sealed partial class StreamEngine
{
    private const int ScanBatchSize = 256;

    private readonly PartitionLog _log;
    private readonly string _stateDirectory;
    private readonly object _gate = new();

    public StreamEngine(string name, PartitionLog log, string stateDirectory, IReadOnlyList<RoutingRule>? rules = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _stateDirectory = stateDirectory ?? throw new ArgumentNullException(nameof(stateDirectory));
        Name = name;
        Rules = rules ?? [];
        Directory.CreateDirectory(_stateDirectory);
    }

    public string Name { get; }

    /// <summary>The broker that owns the stream: in a cluster, commits go through its replicated log.</summary>
    internal MacbethBroker? Owner { get; set; }

    public IReadOnlyList<RoutingRule> Rules { get; }

    /// <summary>Reads up to <paramref name="maxCount"/> matching records after the group's committed offset.</summary>
    public StreamBatch Read(string group, int maxCount)
    {
        ValidateGroup(group);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        lock (_gate)
        {
            var cursor = GetCommittedUnlocked(group);
            var records = new List<LogRecord>();

            while (records.Count < maxCount)
            {
                var batch = _log.Read(cursor, ScanBatchSize);
                if (batch.Count == 0)
                {
                    break;
                }

                foreach (var record in batch)
                {
                    cursor = record.Offset + 1;
                    // What was put into a queue or sent to an exchange is for queues alone, as on the Rust server.
                    if (ExchangeRegistry.IsReserved(record.Envelope.Topic) || !RoutingRule.AnyMatches(Rules, record.Envelope.Topic))
                    {
                        continue;
                    }

                    records.Add(record);
                    if (records.Count == maxCount)
                    {
                        break;
                    }
                }
            }

            return new StreamBatch(records, cursor);
        }
    }

    /// <summary>Returns the committed offset of a group, or the earliest offset when the group has never committed.</summary>
    public long GetCommitted(string group)
    {
        ValidateGroup(group);
        lock (_gate)
        {
            return GetCommittedUnlocked(group);
        }
    }

    /// <summary>Persists the group's next offset atomically (write temp file, flush, rename).</summary>
    public void Commit(string group, long nextOffset)
    {
        ValidateGroup(group);
        ArgumentOutOfRangeException.ThrowIfNegative(nextOffset);
        if (Owner?.Replicator is not null)
        {
            Owner.Replicate<bool>("stream.commit", Name, group, MacbethBroker.Number(nextOffset));
            return;
        }

        Store(group, nextOffset);
    }

    /// <summary>Writes the offset on this node only.</summary>
    internal void Store(string group, long nextOffset)
    {
        lock (_gate)
        {
            // Two names that differ only in case would share one file on Windows.
            if (ListGroups().Any(g => g != group && string.Equals(g, group, StringComparison.OrdinalIgnoreCase)))
            {
                throw new ArgumentException("A consumer group with the same name in different case exists.", nameof(group));
            }

            var path = OffsetPath(group);
            var temp = path + ".tmp";
            using (var fs = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None))
            using (var writer = new StreamWriter(fs))
            {
                writer.Write(nextOffset.ToString(CultureInfo.InvariantCulture));
                writer.Flush();
                fs.Flush(flushToDisk: true);
            }

            File.Move(temp, path, overwrite: true);
        }
    }

    /// <summary>Names of every consumer group that has committed an offset. Groups survive restarts because their offsets are stored on disk.</summary>
    public IReadOnlyList<string> ListGroups()
    {
        lock (_gate)
        {
            return Directory.EnumerateFiles(_stateDirectory, "*.offset")
                .Select(path => Path.GetFileNameWithoutExtension(path))
                .OrderBy(name => name, StringComparer.Ordinal)
                .ToList();
        }
    }

    /// <summary>How far behind the log a group is: the number of records after its committed offset.</summary>
    public long Lag(string group)
    {
        ValidateGroup(group);
        lock (_gate)
        {
            var committed = GetCommittedUnlocked(group);
            return Math.Max(0, _log.NextOffset - Math.Max(committed, _log.StartOffset));
        }
    }

    /// <summary>Moves the group to the first record at or after <paramref name="timestampMs"/>.</summary>
    public long SeekToTimestamp(string group, long timestampMs)
    {
        ValidateGroup(group);
        // Not under the lock: in a cluster the commit waits for other nodes.
        var offset = _log.FindOffsetByTimestamp(timestampMs) ?? _log.NextOffset;
        Commit(group, offset);
        return offset;
    }

    private long GetCommittedUnlocked(string group)
    {
        var path = OffsetPath(group);
        if (!File.Exists(path))
        {
            return _log.EarliestOffset;
        }

        var text = File.ReadAllText(path).Trim();
        return long.Parse(text, NumberStyles.None, CultureInfo.InvariantCulture);
    }

    private string OffsetPath(string group) => Path.Combine(_stateDirectory, group + ".offset");

    private static void ValidateGroup(string group)
    {
        if (group is null || !GroupNamePattern().IsMatch(group))
        {
            throw new ArgumentException("Consumer group names must be 1-128 characters: letters, digits, '.', '_' or '-', starting with a letter or digit.", nameof(group));
        }
    }

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z")]
    private static partial Regex GroupNamePattern();
}
