using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>Broker configuration.</summary>
public sealed record BrokerOptions
{
    public PartitionLogOptions LogOptions { get; init; } = new();

    /// <summary>Retention applied by <see cref="MacbethBroker.ApplyRetention"/>, in bytes across the main log.</summary>
    public long RetentionMaxBytes { get; init; } = 1L * 1024 * 1024 * 1024;
}

/// <summary>
/// Single node that owns the main partition log and every stream and queue defined on it.
/// Streams and queues are filtered cursors over the same log: publishing appends once.
/// Definitions are persisted in <c>definitions.json</c> so that the broker recovers its topology after a restart.
/// </summary>
public sealed class MacbethBroker : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    private readonly string _dataDirectory;
    private readonly BrokerOptions _options;
    private readonly PartitionLog _log;
    private readonly Dictionary<string, StreamEngine> _streams = new(StringComparer.Ordinal);
    private readonly Dictionary<string, QueueLeaseEngine> _queues = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PartitionLog> _deadLetterLogs = new(StringComparer.Ordinal);
    private readonly Dictionary<string, MessageEnvelope> _retained = new(StringComparer.Ordinal);
    private readonly object _gate = new();
    private bool _disposed;

    public MacbethBroker(string dataDirectory, BrokerOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
        _dataDirectory = Path.GetFullPath(dataDirectory);
        _options = options ?? new BrokerOptions();
        Directory.CreateDirectory(_dataDirectory);

        _log = new PartitionLog(Path.Combine(_dataDirectory, "log"), _options.LogOptions);
        LoadDefinitions();
    }

    /// <summary>The shared main log. Exposed for diagnostics and the Control Plane.</summary>
    public PartitionLog Log => _log;

    /// <summary>
    /// Raised after a message is durably appended, outside the broker lock.
    /// Live push consumers (for example the MQTT facade) subscribe here.
    /// </summary>
    public event Action<MessageEnvelope>? MessagePublished;

    /// <summary>Appends a message to the main log and returns its offset. Retained messages are updated when requested.</summary>
    public long Publish(MessageEnvelope envelope, bool retain = false)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        long offset;
        lock (_gate)
        {
            ThrowIfDisposed();
            offset = _log.Append(envelope);
            if (retain)
            {
                if (envelope.Payload.IsEmpty)
                {
                    _retained.Remove(envelope.Topic);
                }
                else
                {
                    _retained[envelope.Topic] = envelope;
                }
            }
        }

        MessagePublished?.Invoke(envelope);
        return offset;
    }

    /// <summary>Retained messages whose topic matches <paramref name="filter"/>.</summary>
    public IReadOnlyList<MessageEnvelope> GetRetained(string filter)
    {
        lock (_gate)
        {
            return _retained.Values.Where(m => TopicMatcher.Matches(filter, m.Topic)).ToList();
        }
    }

    public StreamEngine CreateStream(string name, IReadOnlyList<RoutingRule>? rules = null)
    {
        ValidateName(name);
        lock (_gate)
        {
            ThrowIfDisposed();
            if (_streams.TryGetValue(name, out var existing))
            {
                return existing;
            }

            var stream = new StreamEngine(name, _log, Path.Combine(_dataDirectory, "streams", name), rules);
            _streams[name] = stream;
            SaveDefinitions();
            return stream;
        }
    }

    public QueueLeaseEngine CreateQueue(string name, IReadOnlyList<RoutingRule>? rules = null, QueueOptions? options = null)
    {
        ValidateName(name);
        lock (_gate)
        {
            ThrowIfDisposed();
            if (_queues.TryGetValue(name, out var existing))
            {
                return existing;
            }

            var queueDirectory = Path.Combine(_dataDirectory, "queues", name);
            var deadLetters = new PartitionLog(Path.Combine(queueDirectory, "dlq"), _options.LogOptions);
            _deadLetterLogs[name] = deadLetters;

            var queue = new QueueLeaseEngine(name, _log, queueDirectory, rules, deadLetters, options);
            _queues[name] = queue;
            SaveDefinitions();
            return queue;
        }
    }

    public StreamEngine? GetStream(string name)
    {
        lock (_gate)
        {
            return _streams.GetValueOrDefault(name);
        }
    }

    public QueueLeaseEngine? GetQueue(string name)
    {
        lock (_gate)
        {
            return _queues.GetValueOrDefault(name);
        }
    }

    public IReadOnlyList<string> ListStreams()
    {
        lock (_gate)
        {
            return _streams.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
        }
    }

    public IReadOnlyList<string> ListQueues()
    {
        lock (_gate)
        {
            return _queues.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
        }
    }

    /// <summary>Dead-letter records of a queue, starting at <paramref name="fromOffset"/>.</summary>
    public IReadOnlyList<LogRecord> ReadDeadLetters(string queue, long fromOffset, int maxCount)
    {
        lock (_gate)
        {
            if (!_deadLetterLogs.TryGetValue(queue, out var dlq))
            {
                throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            }

            return dlq.Read(fromOffset, maxCount);
        }
    }

    /// <summary>
    /// Re-publishes dead letters of a queue into the main log, so that the queue delivers them again as new messages.
    /// Progress is stored next to the dead-letter log, so each dead letter is replayed once.
    /// </summary>
    public int ReplayDeadLetters(string queue, int maxCount = 1000)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_deadLetterLogs.TryGetValue(queue, out var dlq))
            {
                throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            }

            var cursorPath = Path.Combine(_dataDirectory, "queues", queue, "dlq.replay");
            var from = File.Exists(cursorPath)
                ? long.Parse(File.ReadAllText(cursorPath).Trim(), NumberStyles.None, CultureInfo.InvariantCulture)
                : 0;

            var records = dlq.Read(from, maxCount);
            foreach (var record in records)
            {
                _log.Append(record.Envelope);
            }

            if (records.Count > 0)
            {
                File.WriteAllText(cursorPath, (records[^1].Offset + 1).ToString(CultureInfo.InvariantCulture));
            }

            return records.Count;
        }
    }

    /// <summary>Reclaims expired leases on every queue. Returns the total number reclaimed.</summary>
    public int ReclaimExpiredLeases()
    {
        lock (_gate)
        {
            return _queues.Values.Sum(q => q.ReclaimExpired());
        }
    }

    /// <summary>Compacts the main log by key and applies size retention. Returns the number of segments removed.</summary>
    public int ApplyRetention()
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            _log.Compact();
            return _log.ApplyRetention(_options.RetentionMaxBytes);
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
            foreach (var queue in _queues.Values)
            {
                queue.Dispose();
            }

            foreach (var dlq in _deadLetterLogs.Values)
            {
                dlq.Dispose();
            }

            _log.Dispose();
        }
    }

    private void LoadDefinitions()
    {
        var path = DefinitionsPath;
        if (!File.Exists(path))
        {
            return;
        }

        var definitions = JsonSerializer.Deserialize<List<StoredDefinition>>(File.ReadAllText(path), JsonOptions) ?? [];
        foreach (var definition in definitions)
        {
            switch (definition.Kind)
            {
                case "stream":
                    _streams[definition.Name] = new StreamEngine(
                        definition.Name, _log, Path.Combine(_dataDirectory, "streams", definition.Name), definition.Rules);
                    break;
                case "queue":
                    var queueDirectory = Path.Combine(_dataDirectory, "queues", definition.Name);
                    var deadLetters = new PartitionLog(Path.Combine(queueDirectory, "dlq"), _options.LogOptions);
                    _deadLetterLogs[definition.Name] = deadLetters;
                    _queues[definition.Name] = new QueueLeaseEngine(
                        definition.Name, _log, queueDirectory, definition.Rules, deadLetters, definition.QueueOptions);
                    break;
            }
        }
    }

    private void SaveDefinitions()
    {
        var definitions = _streams.Values
            .Select(s => new StoredDefinition("stream", s.Name, s.Rules, null))
            .Concat(_queues.Values.Select(q => new StoredDefinition("queue", q.Name, q.Rules, q.Options)))
            .OrderBy(d => d.Kind, StringComparer.Ordinal)
            .ThenBy(d => d.Name, StringComparer.Ordinal)
            .ToList();

        Directory.CreateDirectory(_dataDirectory);
        var temp = DefinitionsPath + ".tmp";
        File.WriteAllText(temp, JsonSerializer.Serialize(definitions, JsonOptions));
        File.Move(temp, DefinitionsPath, overwrite: true);
    }

    private string DefinitionsPath => Path.Combine(_dataDirectory, "definitions.json");

    private static void ValidateName(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > 128 || name.Contains('/') || name.Contains('\\') || name.Contains(".."))
        {
            throw new ArgumentException("Names must be 1-128 characters and must not contain path separators or '..'.", nameof(name));
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);

    /// <summary>On-disk form of a stream or queue definition.</summary>
    public sealed record StoredDefinition(
        string Kind,
        string Name,
        IReadOnlyList<RoutingRule> Rules,
        QueueOptions? QueueOptions);
}
