using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>Broker configuration.</summary>
public sealed record BrokerOptions
{
    /// <summary>Topic permissions whose changes made through the broker are kept and replicated.</summary>
    public Macbeth.Core.Security.TopicAcl? Acl { get; init; }

    public PartitionLogOptions LogOptions { get; init; } = new();

    /// <summary>
    /// Size retention applied by <see cref="MacbethBroker.ApplyRetention"/>, for the main log and for each partition,
    /// by whole segments. Zero or less: no limit.
    /// </summary>
    public long RetentionMaxBytes { get; init; } = 1L * 1024 * 1024 * 1024;

    /// <summary>Records older than this are removed by <see cref="MacbethBroker.ApplyRetention"/>. Null: no limit.</summary>
    public TimeSpan? RetentionMaxAge { get; init; }

    /// <summary>
    /// The broker is a node of a cluster (<see cref="Replication.ClusterNode"/>): its data is rebuilt from the replicated
    /// log at every start, and is not flushed file by file.
    /// </summary>
    public bool Replicated { get; init; }

    /// <summary>
    /// True (the default): <see cref="MacbethBroker.ApplyRetention"/> also compacts the main log by key. False when
    /// compaction has its own schedule, or none: <see cref="MacbethBroker.CompactLog"/> does it.
    /// </summary>
    public bool CompactWithRetention { get; init; } = true;

    /// <summary>
    /// The cluster mixes .NET and Rust nodes (or will): queues, exchanges and streams then follow the rules of the
    /// Rust server. Set it on every .NET node, from the first start of the cluster.
    /// </summary>
    public bool Portable { get; init; }
}

/// <summary>
/// Single node that owns the main partition log and every stream and queue defined on it.
/// Streams and queues are filtered cursors over the same log: publishing appends once.
/// Definitions are persisted in <c>definitions.json</c> so that the broker recovers its topology after a restart.
/// </summary>
public sealed partial class MacbethBroker : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    private readonly string _dataDirectory;
    private readonly BrokerOptions _options;
    private readonly PartitionLog _log;
    private readonly Dictionary<string, StreamEngine> _streams = new(StringComparer.Ordinal);
    private readonly Dictionary<string, QueueLeaseEngine> _queues = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PartitionLog> _deadLetterLogs = new(StringComparer.Ordinal);
    private readonly RetainedStore _retained;
    private readonly object _gate = new();
    private bool _disposed;

    private const int MaxPartitionedTopics = 1024;
    private readonly Dictionary<string, PartitionedTopic> _partitioned = new(StringComparer.Ordinal);

    public MacbethBroker(string dataDirectory, BrokerOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
        _dataDirectory = Path.GetFullPath(dataDirectory);
        _options = options ?? new BrokerOptions();
        Directory.CreateDirectory(_dataDirectory);
        if (_options.Replicated)
        {
            ResetDerivedState();
            _options = _options with { LogOptions = _options.LogOptions with { FlushOnAppend = false } };
        }

        OpenAcl();
        _log = new PartitionLog(Path.Combine(_dataDirectory, "log"), _options.LogOptions);
        Exchanges = new ExchangeRegistry(Path.Combine(_dataDirectory, "exchanges.json"));
        _retained = new RetainedStore(Path.Combine(_dataDirectory, "retained.log"));
        LoadDefinitions();
        RecoverTransactions();
    }

    public ExchangeRegistry Exchanges { get; }

    public string DataDirectory => _dataDirectory;

    /// <summary>Set in cluster mode: the main log is then written only through the replicated log.</summary>
    public Replication.ClusterNode? Cluster { get; internal set; }

    internal bool Replicated => _options.Replicated;

    private readonly List<MacbethBroker> _shards = [];

    /// <summary>The broker that holds the partitions of one partition group; closed with this one.</summary>
    internal MacbethBroker OpenShard(int group)
    {
        var shard = new MacbethBroker(Path.Combine(_dataDirectory, "groups", "g" + group.ToString(CultureInfo.InvariantCulture)), _options);
        lock (_gate) _shards.Add(shard);
        return shard;
    }

    /// <summary>A committed message of the replicated log.</summary>
    internal long ApplyReplicated(MessageEnvelope envelope)
    {
        long offset;
        lock (_gate)
        {
            ThrowIfDisposed();
            // Not flushed here: the replicated log is, and everything is appended again from it at start.
            offset = _log.AppendBuffered(envelope);
        }

        RaisePublished(envelope);
        if (Portable)
        {
            _toFeed.Add(envelope);
            FeedPending(); // the message, then the dead-letter copies it caused
            FeedPending();
        }

        return offset;
    }

    public void DeclareExchange(string name, ExchangeType type)
    {
        if (Replicator is not null)
        {
            Replicate<bool>("exchange.declare", name, Number((int)type));
            return;
        }

        Exchanges.Declare(name, type);
    }

    /// <summary>Binds a queue: it receives what is published to the exchange from now on and matches the pattern.</summary>
    public void Bind(string exchange, string queue, string pattern)
    {
        if (Replicator is not null)
        {
            Replicate<bool>("exchange.bind", exchange, queue, pattern);
            return;
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (queue.StartsWith(ExchangeRegistry.ExchangePrefix, StringComparison.Ordinal))
            {
                if (Exchanges.TypeOf(queue[ExchangeRegistry.ExchangePrefix.Length..]) is null)
                {
                    throw new KeyNotFoundException($"Exchange '{queue}' does not exist.");
                }
            }
            else if (!_queues.ContainsKey(queue)) throw new KeyNotFoundException($"Queue '{queue}' does not exist.");

            Exchanges.Bind(exchange, queue, pattern, _log.NextOffset);
        }
    }

    public bool Unbind(string exchange, string queue, string pattern)
    {
        if (Replicator is not null)
        {
            return Replicate<bool>("exchange.unbind", exchange, queue, pattern);
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            return Exchanges.Unbind(exchange, queue, pattern, _log.NextOffset);
        }
    }

    /// <summary>The queues that a message with this routing key would reach now.</summary>
    public IReadOnlyList<string> RouteExchange(string exchange, string routingKey)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            return Exchanges.Route(exchange, routingKey);
        }
    }

    /// <summary>Removes a queue, its messages, its dead letters and its bindings. False when there is no such queue.</summary>
    public bool DeleteQueue(string name)
    {
        if (Replicator is not null) return Replicate<bool>("queue.delete", name);
        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_queues.Remove(name, out var queue)) return false;
            queue.Dispose();
            if (_deadLetterLogs.Remove(name, out var deadLetters)) deadLetters.Dispose();
            Exchanges.RemoveDestination(name);
            SaveDefinitions();
            var directory = Path.Combine(_dataDirectory, "queues", name);
            if (Directory.Exists(directory)) Directory.Delete(directory, recursive: true);
            return true;
        }
    }

    /// <summary>Removes an exchange and every binding from or to it.</summary>
    public bool DeleteExchange(string name)
    {
        if (Replicator is not null) return Replicate<bool>("exchange.delete", name);
        lock (_gate)
        {
            ThrowIfDisposed();
            return Exchanges.Remove(name);
        }
    }

    /// <summary>
    /// The dead letters of a queue that were not replayed or dropped yet, oldest first. Whoever forwards them sends
    /// them on and then calls <see cref="DropDeadLetters"/>: a failure in between sends them again.
    /// </summary>
    public IReadOnlyList<(long Offset, MessageEnvelope Envelope, int Priority)> PeekDeadLetters(string queue, int maxCount = 100)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            if (Portable)
            {
                return Core(queue).Dead.Take(maxCount).Select(m => ((long)m.Offset, DeadEnvelope(m), m.Priority)).ToList();
            }

            if (!_deadLetterLogs.TryGetValue(queue, out var dlq)) throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            var target = _queues[queue];
            return dlq.Read(ReplayedUnlocked(queue), maxCount).Select(r => (r.Offset, r.Envelope, target.DeadPriority(r.Offset))).ToList();
        }
    }

    /// <summary>The dead letters up to this offset are not returned or replayed again.</summary>
    public void DropDeadLetters(string queue, long throughOffset)
    {
        if (Replicator is not null)
        {
            Replicate<bool>("queue.deadletters.drop", queue, Number(throughOffset));
            return;
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_deadLetterLogs.ContainsKey(queue)) throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            if (throughOffset + 1 > ReplayedUnlocked(queue))
            {
                File.WriteAllText(Path.Combine(_dataDirectory, "queues", queue, "dlq.replay"), (throughOffset + 1).ToString(CultureInfo.InvariantCulture));
            }
        }
    }

    private long ReplayedUnlocked(string queue)
    {
        var path = Path.Combine(_dataDirectory, "queues", queue, "dlq.replay");
        return File.Exists(path) ? long.Parse(File.ReadAllText(path).Trim(), NumberStyles.None, CultureInfo.InvariantCulture) : 0;
    }

    /// <summary>Publishes to an exchange and returns how many queues receive the message. With none, nothing is stored.</summary>
    public int PublishToExchange(string exchange, string routingKey, ReadOnlyMemory<byte> payload, string? key = null, int priority = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(priority);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(priority, 9);
        if (routingKey is null || !TopicMatcher.IsValidTopicName(routingKey))
        {
            throw new ArgumentException("A routing key is a topic name without wildcards.", nameof(routingKey));
        }

        if (Replicator is not null)
        {
            return Replicate<int>("exchange.publish", exchange, routingKey, Convert.ToBase64String(payload.Span), key, Number(priority));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            var queues = Exchanges.Route(exchange, routingKey);
            if (queues.Count > 0)
            {
                var marked = priority == 0 ? exchange : $"{exchange};{priority}";
                _log.Append(new MessageEnvelope($"{ExchangeRegistry.TopicPrefix}{marked}/{routingKey}", payload, Replicating.Now, key));
            }

            return queues.Count;
        }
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
        if (ExchangeRegistry.IsReserved(envelope.Topic))
        {
            throw new ArgumentException("Topics starting with '$x/' or '$q/' belong to the exchanges and the queues: use PublishToExchange.", nameof(envelope));
        }

        // Cluster mode: the leader replicates it (a follower throws NotLeaderException); it is appended and
        // announced when committed. A retained message is then given to every node too.
        var cluster = Cluster;
        long offset = cluster?.Publish(envelope) ?? 0;
        lock (_gate)
        {
            ThrowIfDisposed();
            if (cluster is null)
            {
                offset = _log.AppendBuffered(envelope);
            }

            if (retain && cluster is null)
            {
                _retained.Set(envelope);
            }
        }

        if (retain && cluster is null)
        {
            _retained.Save(envelope.Topic);
        }

        if (cluster is not null)
        {
            // Not in a mixed cluster without Portable: there is no command both implementations would take.
            if (retain && !cluster.IsMixed) Replicate<object>("retain", envelope.Properties.IsEmpty ? Arguments(envelope) : [.. Arguments(envelope), Convert.ToBase64String(envelope.Properties.Span)]);
            return offset;
        }

        // Outside the lock: concurrent publishers share one flush to disk.
        _log.WaitDurable(offset);
        MessagePublished?.Invoke(envelope);
        return offset;
    }

    /// <summary>Publishes several messages with one flush to disk; returns the offsets of the first and the last.</summary>
    public (long First, long Last) PublishBatch(IReadOnlyList<MessageEnvelope> envelopes)
    {
        ArgumentNullException.ThrowIfNull(envelopes);
        ArgumentOutOfRangeException.ThrowIfZero(envelopes.Count);
        if (envelopes.Any(e => ExchangeRegistry.IsReserved(e.Topic)))
        {
            throw new ArgumentException("Topics starting with '$x/' belong to the exchanges.", nameof(envelopes));
        }

        if (Cluster is not null)
        {
            var replicated = envelopes.Select(e => Publish(e)).ToList();
            return (replicated[0], replicated[^1]);
        }

        long first = -1, last = -1;
        lock (_gate)
        {
            ThrowIfDisposed();
            foreach (var envelope in envelopes)
            {
                last = _log.AppendBuffered(envelope);
                if (first < 0) first = last;
            }
        }

        _log.WaitDurable(last);
        foreach (var envelope in envelopes) MessagePublished?.Invoke(envelope);
        return (first, last);
    }

    /// <summary>Dead letters of a queue not put back yet.</summary>
    public long DeadLetterCount(string queue)
    {
        lock (_gate)
        {
            if (Portable) return Core(queue).Dead.Count;
            if (!_deadLetterLogs.TryGetValue(queue, out var dlq)) throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            var cursor = Path.Combine(_dataDirectory, "queues", queue, "dlq.replay");
            var replayed = File.Exists(cursor) ? long.Parse(File.ReadAllText(cursor).Trim(), NumberStyles.None, CultureInfo.InvariantCulture) : 0;
            return dlq.NextOffset - Math.Max(replayed, dlq.EarliestOffset);
        }
    }

    private static MessageEnvelope DeadEnvelope(PortableQueue.Message message) => new(message.Topic, message.Payload, message.BornMs, message.Key);

    /// <summary>Retained messages whose topic matches <paramref name="filter"/>.</summary>
    public IReadOnlyList<MessageEnvelope> GetRetained(string filter)
    {
        lock (_gate)
        {
            return _retained.Messages.Where(m => TopicMatcher.Matches(filter, m.Topic)).ToList();
        }
    }

    /// <summary>Creates a partitioned topic, or returns it when it exists with the same partition count.</summary>
    public PartitionedTopic CreatePartitionedTopic(string name, int partitions)
    {
        if (!PartitionedTopic.IsValidName(name))
        {
            throw new ArgumentException("Topic names are 1-64 lower-case letters, digits, '-', '_' or '.', starting and ending with a letter or digit.", nameof(name));
        }

        if (Replicator is { } cluster)
        {
            cluster.Execute(string.Create(CultureInfo.InvariantCulture, $"PC {name} {partitions}"));
            return GetPartitionedTopic(name)!;
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (OpenPartitioned(name) is { } existing)
            {
                return existing.PartitionCount == partitions
                    ? existing
                    : throw new ArgumentException("The topic exists with a different number of partitions.", nameof(partitions));
            }

            return CreatePartitionedTopicHere(name, partitions);
        }
    }

    /// <summary>Creates a topic that does not exist yet, on this node only.</summary>
    private PartitionedTopic CreatePartitionedTopicHere(string name, int partitions)
    {
        lock (_gate)
        {
            if (ListPartitionedTopics().Count >= MaxPartitionedTopics)
            {
                throw new ArgumentException("Too many partitioned topics.", nameof(name));
            }

            var topic = PartitionedTopic.Create(PartitionedDirectory(name), partitions, _options.LogOptions);
            topic.Owner = this;
            return _partitioned[name] = topic;
        }
    }

    public PartitionedTopic? GetPartitionedTopic(string name)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            return PartitionedTopic.IsValidName(name) ? OpenPartitioned(name) : null;
        }
    }

    public IReadOnlyList<string> ListPartitionedTopics()
    {
        var root = Path.Combine(_dataDirectory, "partitioned");
        return Directory.Exists(root)
            ? Directory.EnumerateDirectories(root, "t-*").Select(d => Path.GetFileName(d)[2..]).Order(StringComparer.Ordinal).ToList()
            : [];
    }

    private string PartitionedDirectory(string name) => Path.Combine(_dataDirectory, "partitioned", "t-" + name);

    private PartitionedTopic? OpenPartitioned(string name)
    {
        if (_partitioned.TryGetValue(name, out var open))
        {
            return open;
        }

        return File.Exists(Path.Combine(PartitionedDirectory(name), "partitions"))
            ? _partitioned[name] = PartitionedTopic.Open(PartitionedDirectory(name), _options.LogOptions).OwnedBy(this)
            : null;
    }

    public StreamEngine CreateStream(string name, IReadOnlyList<RoutingRule>? rules = null)
    {
        ValidateName(name);
        if (Replicator is not null)
        {
            return Replicate<StreamEngine>("stream.create", name, Json(rules ?? []));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (_streams.TryGetValue(name, out var existing))
            {
                return existing;
            }

            RefuseCaseCollision(_streams.Keys, name);
            var stream = new StreamEngine(name, _log, Path.Combine(_dataDirectory, "streams", name), rules) { Owner = this };
            _streams[name] = stream;
            SaveDefinitions();
            return stream;
        }
    }

    public QueueLeaseEngine CreateQueue(string name, IReadOnlyList<RoutingRule>? rules = null, QueueOptions? options = null)
    {
        ValidateName(name);
        if (Replicator is not null)
        {
            return Replicate<QueueLeaseEngine>("queue.create", name, Json(rules ?? []), Json(options ?? new QueueOptions()));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (_queues.TryGetValue(name, out var existing))
            {
                return existing;
            }

            RefuseCaseCollision(_queues.Keys, name);
            var queueDirectory = Path.Combine(_dataDirectory, "queues", name);
            var deadLetters = new PartitionLog(Path.Combine(queueDirectory, "dlq"), _options.LogOptions);
            _deadLetterLogs[name] = deadLetters;

            var queue = NewQueue(name, queueDirectory, rules, deadLetters, options);
            _queues[name] = queue;
            SaveDefinitions();
            return queue;
        }
    }

    /// <summary>
    /// Replaces the options of a queue; its messages stay. A shorter limit that drops applies at once. What the
    /// declaration of a client left with the queue is kept. False when there is no such queue.
    /// </summary>
    public bool SetQueueOptions(string name, QueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        QueueLeaseEngine.Validate(options);
        if (Replicator is not null)
        {
            return Replicate<bool>("queue.options", name, Json(options));
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (!_queues.TryGetValue(name, out var queue)) return false;
            queue.ChangeOptions(options with { ClientData = queue.Options.ClientData, FromNow = queue.Options.FromNow });
            SaveDefinitions();
            return true;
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
            if (Portable)
            {
                return Core(queue).Dead.Where(m => (long)m.Offset >= fromOffset).Take(maxCount).Select(m => new LogRecord((long)m.Offset, DeadEnvelope(m))).ToList();
            }

            if (!_deadLetterLogs.TryGetValue(queue, out var dlq))
            {
                throw new KeyNotFoundException($"Queue '{queue}' does not exist.");
            }

            return dlq.Read(fromOffset, maxCount);
        }
    }

    /// <summary>
    /// Puts dead letters of a queue back into it: they are appended to the main log as new messages of that queue.
    /// Progress is stored next to the dead-letter log, so each dead letter is replayed once.
    /// </summary>
    public int ReplayDeadLetters(string queue, int maxCount = 1000)
    {
        if (Replicator is not null)
        {
            return Replicate<int>("queue.replay", queue, Number(maxCount));
        }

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
            var target = _queues[queue];
            foreach (var record in records)
            {
                // Directly: the rules of the queue need not take the topic of a message that was put in it.
                target.EnqueueWithPriority(record.Envelope, target.DeadPriority(record.Offset));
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

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _shards.ForEach(s => s.Dispose());
            foreach (var queue in _queues.Values)
            {
                queue.Dispose();
            }

            foreach (var dlq in _deadLetterLogs.Values)
            {
                dlq.Dispose();
            }

            foreach (var topic in _partitioned.Values)
            {
                topic.Dispose();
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
                        definition.Name, _log, Path.Combine(_dataDirectory, "streams", definition.Name), definition.Rules) { Owner = this };
                    break;
                case "queue":
                    var queueDirectory = Path.Combine(_dataDirectory, "queues", definition.Name);
                    var deadLetters = new PartitionLog(Path.Combine(queueDirectory, "dlq"), _options.LogOptions);
                    _deadLetterLogs[definition.Name] = deadLetters;
                    _queues[definition.Name] = NewQueue(definition.Name, queueDirectory, definition.Rules, deadLetters, definition.QueueOptions);
                    break;
            }
        }
    }

    private QueueLeaseEngine NewQueue(string name, string directory, IReadOnlyList<RoutingRule>? rules, PartitionLog deadLetters, QueueOptions? options) =>
        new(name, _log, directory, rules, deadLetters, options, clockMs: () => Replicating.Now,
            exchangeAccepts: (topic, offset) => Exchanges.Accepts(name, topic, offset), owner: this);

    private void SaveDefinitions()
    {
        var definitions = _streams.Values
            .Select(s => new StoredDefinition("stream", s.Name, s.Rules, null))
            .Concat(_queues.Values.Where(_ => !Portable).Select(q => new StoredDefinition("queue", q.Name, q.Rules, q.Options)))
            .OrderBy(d => d.Kind, StringComparer.Ordinal)
            .ThenBy(d => d.Name, StringComparer.Ordinal)
            .ToList();

        Directory.CreateDirectory(_dataDirectory);
        var temp = DefinitionsPath + ".tmp";
        File.WriteAllText(temp, JsonSerializer.Serialize(definitions, JsonOptions));
        File.Move(temp, DefinitionsPath, overwrite: true);
    }

    private string DefinitionsPath => Path.Combine(_dataDirectory, "definitions.json");

    /// <summary>Two names that differ only in case would share one directory on Windows.</summary>
    private static void RefuseCaseCollision(IEnumerable<string> existing, string name)
    {
        if (existing.Contains(name, StringComparer.OrdinalIgnoreCase))
        {
            throw new ArgumentException("The same name in different case already exists.", nameof(name));
        }
    }

    /// <summary>A name becomes a directory name: one plain path segment, valid on Windows and Linux.</summary>
    private static void ValidateName(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > 128 || name[0] == '.' || name[^1] is '.' or ' '
            || name.Contains("..") || name.AsSpan().IndexOfAny("/\\:*?\"<>|") >= 0 || name.Any(char.IsControl))
        {
            throw new ArgumentException("Names must be 1-128 characters, without path separators, ':*?\"<>|' or '..', and must not start or end with a dot.", nameof(name));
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
