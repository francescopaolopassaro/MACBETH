using System.Globalization;
using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Delivery.Replication;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>What the thread applying a committed command sees.</summary>
internal static class Replicating
{
    /// <summary>True while a committed command runs: engines then act, instead of replicating.</summary>
    [ThreadStatic] public static bool Applying;

    /// <summary>The time the leader chose for the command being applied.</summary>
    [ThreadStatic] public static long? Time;

    /// <summary>Random part of the lease tokens of the command being applied.</summary>
    [ThreadStatic] public static string? Nonce;

    /// <summary>Messages published by the command, announced to subscribers after it.</summary>
    [ThreadStatic] public static List<MessageEnvelope>? Published;

    public static long Now => Time ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}

/// <summary>
/// Cluster mode. Every change is a command of the replicated log, applied by every node in the same order:
/// <c>PC</c> (create a partitioned topic), <c>PG</c> (add partitions), <c>PP</c> (publish to it) and <c>TX</c> (transaction, group offsets) mean
/// the same as in the Rust server; <c>NS</c> carries the operations of the .NET queues, streams and exchanges.
/// </summary>
public sealed partial class MacbethBroker
{
    /// <summary>The cluster to send a change to, or null when the change is to be made here and now.</summary>
    internal ClusterNode? Replicator => Replicating.Applying ? null : Cluster;

    internal void RaisePublished(MessageEnvelope envelope)
    {
        if (Replicating.Published is { } later)
        {
            later.Add(envelope);
        }
        else
        {
            MessagePublished?.Invoke(envelope);
        }
    }

    /// <summary>Removes what is rebuilt from the replicated log, when there is one.</summary>
    private void ResetDerivedState()
    {
        var raft = Path.Combine(_dataDirectory, "raft");
        if (!File.Exists(Path.Combine(raft, "raft.log")))
        {
            return;
        }

        // With a snapshot, the logs stay up to where it saw them; without one, everything goes.
        string[] directories = ["log", "queues", "streams", "partitioned"];
        if (ReadSnapshot(raft) is var (meta, lines))
        {
            CutBack(meta, lines);
            directories = ["streams"];
        }

        foreach (var name in directories)
        {
            var directory = Path.Combine(_dataDirectory, name);
            if (Directory.Exists(directory)) Directory.Delete(directory, recursive: true);
        }

        foreach (var name in new[] { "definitions.json", "exchanges.json", "transaction.journal", "transaction.producers", "acl.json" })
        {
            File.Delete(Path.Combine(_dataDirectory, name));
        }
    }

    // ---- encoding ----

    private static string Key(string? key) => key is null ? "-" : "=" + Base64(key);

    internal T Replicate<T>(string operation, params string?[] arguments)
    {
        var cluster = Cluster!;
        if (cluster.IsMixed)
        {
            throw new NotSupportedException(Portable
                ? "A .NET node of this cluster lacks Portable: set it on every .NET node."
                : "Queues, streams and exchanges of a cluster that mixes .NET and Rust nodes need Portable on every .NET node.");
        }

        if (Portable) return ReplicatePortable<T>(operation, arguments);

        var json = JsonSerializer.SerializeToUtf8Bytes<string?[]>([operation, Guid.NewGuid().ToString("N"), .. arguments]);
        return (T)cluster.Execute(string.Create(CultureInfo.InvariantCulture, $"NS {DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()} {Convert.ToBase64String(json)}"))!;
    }

    internal static string Number(long value) => value.ToString(CultureInfo.InvariantCulture);

    internal static string?[] Arguments(MessageEnvelope e) =>
        [e.Topic, Convert.ToBase64String(e.Payload.Span), Number(e.TimestampMs), e.Key, Number(e.DeliveryQos)];

    internal static string Json<T>(T value) => JsonSerializer.Serialize(value);

    internal PublishedMessage ReplicatePublish(string topic, MessageEnvelope e, string? producerId, long sequence) =>
        (PublishedMessage)Cluster!.Execute(string.Create(CultureInfo.InvariantCulture,
            $"PP {producerId ?? "-"} {sequence} {e.TimestampMs} {Base64(topic)} {Key(e.Key)} {Convert.ToBase64String(e.Payload.Span)}"))!;

    internal void ReplicateOffset(string topic, string group, int partition, long next) =>
        Cluster!.Execute(string.Create(CultureInfo.InvariantCulture, $"TX - 0 O:{topic}:{group}:{partition}:{next}"));

    internal void ReplicateGrow(string topic, int partitions) =>
        Cluster!.Execute(string.Create(CultureInfo.InvariantCulture, $"PG {topic} {partitions}"));

    /// <summary>The leader checks the group offsets, and the whole transaction is one command.</summary>
    private TransactionResult ReplicateTransaction(Transaction transaction, string? producerId, long sequence)
    {
        var cluster = Cluster!;
        cluster.RequireLeader();
        if (cluster.PartitionGroups > 0 && transaction.Partitioned.Count > 0)
        {
            throw new NotSupportedException("With partition groups a transaction cannot publish to partitioned topics: their partitions have different leaders.");
        }

        var entry = new StringBuilder().Append(CultureInfo.InvariantCulture, $"TX {producerId ?? "-"} {sequence}");
        void Message(string kind, string topic, MessageEnvelope e) =>
            entry.Append(CultureInfo.InvariantCulture, $" {kind}:{e.TimestampMs}:{Base64(topic)}:{Key(e.Key)}:{Convert.ToBase64String(e.Payload.Span)}");

        foreach (var message in transaction.Messages)
        {
            if (message.Topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal))
            {
                throw new ArgumentException("Topics starting with '$x/' belong to the exchanges.", nameof(transaction));
            }

            _log.Validate(message);
            Message("L", message.Topic, message);
        }

        foreach (var (name, message) in transaction.Partitioned) Message("P", name, message);
        foreach (var o in transaction.Offsets)
        {
            var topic = GetPartitionedTopic(o.Topic) ?? throw new KeyNotFoundException($"Partitioned topic '{o.Topic}' does not exist.");
            topic.Check(o.Group, o.Member, o.Generation, o.Partition, o.NextOffset);
            entry.Append(CultureInfo.InvariantCulture, $" O:{o.Topic}:{o.Group}:{o.Partition}:{o.NextOffset}");
        }

        return (TransactionResult)cluster.Execute(entry.ToString())!;
    }

    // ---- applying ----

    /// <summary>Runs one committed command (other than a plain publish) and returns what its caller gets.</summary>
    internal object? ApplyCommand(string[] f)
    {
        switch (f[0])
        {
            case "PC":
                CreatePartitionedTopic(f[1], int.Parse(f[2], CultureInfo.InvariantCulture));
                return true;
            case "PG":
                (GetPartitionedTopic(f[1]) ?? throw new KeyNotFoundException($"Partitioned topic '{f[1]}' does not exist."))
                    .AddPartitions(int.Parse(f[2], CultureInfo.InvariantCulture));
                return true;
            case "PQ":
            {
                // A partition group: the partition was chosen by the leader.
                var envelope = new MessageEnvelope(Text(f[5]), Convert.FromBase64String(f[7]),
                    long.Parse(f[4], CultureInfo.InvariantCulture), f[6] == "-" ? null : Text(f[6][1..]));
                var topic = GetPartitionedTopic(envelope.Topic) ?? throw new KeyNotFoundException($"Partitioned topic '{envelope.Topic}' does not exist.");
                return topic.PublishTo(int.Parse(f[1], CultureInfo.InvariantCulture), envelope, f[2] == "-" ? null : f[2], long.Parse(f[3], CultureInfo.InvariantCulture));
            }

            case "PP":
            {
                var envelope = new MessageEnvelope(Text(f[4]), Convert.FromBase64String(f[6]),
                    long.Parse(f[3], CultureInfo.InvariantCulture), f[5] == "-" ? null : Text(f[5][1..]));
                var topic = GetPartitionedTopic(envelope.Topic) ?? throw new KeyNotFoundException($"Partitioned topic '{envelope.Topic}' does not exist.");
                return topic.Publish(envelope, f[1] == "-" ? null : f[1], long.Parse(f[2], CultureInfo.InvariantCulture));
            }

            case "TX":
                var result = ApplyTransaction(f);
                if (Portable)
                {
                    FeedPending(); // the messages of the transaction, then the dead-letter copies they caused
                    FeedPending();
                }

                return result;

            case "LT":
                return ApplyTrim(f);
            case "NS":
            {
                var a = JsonSerializer.Deserialize<string?[]>(Convert.FromBase64String(f[2]))!;
                Replicating.Time = long.Parse(f[1], CultureInfo.InvariantCulture);
                Replicating.Nonce = a[1];
                return ApplyOperation(a[0]!, a[2..]);
            }

            case "CV" when PortableConfigured:
                return ApplyConversion(f);
            case "CV":
                throw new InvalidDataException("The queues of this cluster were converted: set Portable on every .NET node.");
            case "RS" or "AQ" when Portable:
                return ApplyPortable(f);
            case "RS" or "AQ":
                throw new InvalidDataException("This entry is a queue command of a mixed cluster: set Portable on every .NET node.");
            default:
                throw new InvalidDataException("Bad cluster entry.");
        }
    }

    private object? ApplyOperation(string operation, string?[] a)
    {
        int Int(int i) => int.Parse(a[i]!, CultureInfo.InvariantCulture);
        long Long(int i) => long.Parse(a[i]!, CultureInfo.InvariantCulture);
        MessageEnvelope Envelope(int i) =>
            new(a[i]!, Convert.FromBase64String(a[i + 1]!), Long(i + 2), a[i + 3]) { DeliveryQos = byte.Parse(a[i + 4]!, CultureInfo.InvariantCulture) };
        QueueLeaseEngine Queue() => GetQueue(a[0]!) ?? throw new KeyNotFoundException($"Queue '{a[0]}' does not exist.");
        StreamEngine Stream() => GetStream(a[0]!) ?? throw new KeyNotFoundException($"Stream '{a[0]}' does not exist.");

        switch (operation)
        {
            case "queue.create":
                return CreateQueue(a[0]!, JsonSerializer.Deserialize<List<RoutingRule>>(a[1]!), JsonSerializer.Deserialize<QueueOptions>(a[2]!));
            case "queue.enqueue":
                return Queue().EnqueueWithPriority(Envelope(2), Int(1));
            case "queue.dequeue":
                return Queue().Dequeue(Int(1), a[2] is null ? null : TimeSpan.FromTicks(Long(2)));
            case "queue.ack":
                return Queue().Ack(a[1]!);
            case "queue.nack":
                return Queue().Nack(a[1]!, TimeSpan.FromTicks(Long(2)));
            case "queue.reject":
                return Queue().Reject(a[1]!);
            case "queue.purge":
                return Queue().Purge();
            case "queue.catchup":
                Queue().CatchUp();
                return true;
            case "queue.expire":
                Queue().ExpireDue();
                return true;
            case "queue.release":
                return Queue().ReleaseHeld();
            case "queue.delete":
                return DeleteQueue(a[0]!);
            case "queue.deadletters.drop":
                DropDeadLetters(a[0]!, Long(1));
                return true;
            case "exchange.delete":
                return DeleteExchange(a[0]!);
            case "queue.replay":
                return ReplayDeadLetters(a[0]!, Int(1));
            case "acl.add":
                return ChangeAcl(new AclChange(true, a[0]!, Enum.Parse<Macbeth.Core.Security.AclAction>(a[1]!), a[2]!, a[3] == "1")) || true;
            case "acl.remove":
                return ChangeAcl(new AclChange(false, a[0]!, Enum.Parse<Macbeth.Core.Security.AclAction>(a[1]!), a[2]!, false));
            case "stream.create":
                return CreateStream(a[0]!, JsonSerializer.Deserialize<List<RoutingRule>>(a[1]!));
            case "queue.options":
                return SetQueueOptions(a[0]!, JsonSerializer.Deserialize<QueueOptions>(a[1]!)!);
            case "locks":
                return ApplyLock(a[0]!.Split(' '));
            case "retain":
                // a: topic, payload, time, key, delivery QoS and, for MQTT 5, the properties
                lock (_gate) Retained(new MessageEnvelope(a[0]!, Convert.FromBase64String(a[1]!), Long(2), a[3])
                {
                    DeliveryQos = byte.Parse(a[4]!, CultureInfo.InvariantCulture),
                    Properties = a.Length > 5 ? Convert.FromBase64String(a[5]!) : default(ReadOnlyMemory<byte>),
                });
                return true;
            case "stream.commit":
                Stream().Commit(a[1]!, Long(2));
                return true;
            case "exchange.declare":
                DeclareExchange(a[0]!, (ExchangeType)Int(1));
                return true;
            case "exchange.bind":
                Bind(a[0]!, a[1]!, a[2]!);
                return true;
            case "exchange.unbind":
                return Unbind(a[0]!, a[1]!, a[2]!);
            case "exchange.publish":
                return PublishToExchange(a[0]!, a[1]!, Convert.FromBase64String(a[2]!), a[3], a.Length > 4 ? Int(4) : 0);
            default:
                throw new InvalidDataException("Unknown cluster operation.");
        }
    }

    private TransactionResult ApplyTransaction(string[] f)
    {
        var producer = f[1] == "-" ? null : f[1];
        var sequence = long.Parse(f[2], CultureInfo.InvariantCulture);
        lock (_gate)
        {
            if (producer is not null)
            {
                if (_transactionProducers.TryGetValue(producer, out var last) && sequence <= last) return new TransactionResult(true, [], []);
                if (!_transactionProducers.ContainsKey(producer) && _transactionProducers.Count >= MaxTransactionProducers)
                {
                    throw new ArgumentException("Too many producers.");
                }
            }

            var operations = f.Skip(3).Select(o => o.Split(':')).ToList();
            MessageEnvelope Envelope(string[] o) =>
                new(Text(o[2]), Convert.FromBase64String(o[4]), long.Parse(o[1], CultureInfo.InvariantCulture), o[3] == "-" ? null : Text(o[3][1..]));
            var messages = operations.Where(o => o[0] == "L").Select(Envelope).ToList();
            var partitioned = operations.Where(o => o[0] == "P").Select(Envelope).ToList();
            var offsets = operations.Where(o => o[0] == "O").ToList();

            var topics = new SortedDictionary<string, PartitionedTopic>(StringComparer.Ordinal);
            foreach (var name in partitioned.Select(p => p.Topic).Concat(offsets.Select(o => o[1])))
            {
                topics[name] = OpenPartitioned(name) ?? throw new KeyNotFoundException($"Partitioned topic '{name}' does not exist.");
            }

            var held = new Stack<object>();
            try
            {
                foreach (var topic in topics.Values)
                {
                    Monitor.Enter(topic.Gate);
                    held.Push(topic.Gate);
                }

                var stored = new List<long>();
                var placed = new List<PublishedMessage>();
                using (_log.Hold())
                {
                    foreach (var message in messages)
                    {
                        stored.Add(_log.AppendBuffered(message));
                        RaisePublished(message);
                        if (Portable) _toFeed.Add(message);
                    }
                }

                foreach (var message in partitioned) placed.Add(topics[message.Topic].Publish(message));
                foreach (var o in offsets)
                {
                    topics[o[1]].StoreOffset(o[2], int.Parse(o[3], CultureInfo.InvariantCulture), long.Parse(o[4], CultureInfo.InvariantCulture));
                }

                if (producer is not null) _transactionProducers[producer] = sequence;
                return new TransactionResult(false, stored, placed);
            }
            finally
            {
                while (held.TryPop(out var gate)) Monitor.Exit(gate);
            }
        }
    }
}
