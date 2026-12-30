using System.Globalization;
using System.Text;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>What a committed transaction stored: offsets of the main log and of the partitioned topics, in order.</summary>
public sealed record TransactionResult(bool Duplicate, IReadOnlyList<long> Offsets, IReadOnlyList<PublishedMessage> Partitioned);

/// <summary>
/// Messages and consumer group offsets that take effect together or not at all. Nothing happens until
/// <see cref="Commit"/>; to abort, do not call it. Create one with <see cref="MacbethBroker.BeginTransaction"/>.
/// </summary>
public sealed class Transaction
{
    public const int MaxOperations = 1000;
    public const long MaxBytes = 8 * 1024 * 1024;

    private readonly MacbethBroker _broker;
    private long _bytes;
    private bool _committed;

    internal Transaction(MacbethBroker broker) => _broker = broker;

    internal List<MessageEnvelope> Messages { get; } = [];

    internal List<(string Topic, MessageEnvelope Envelope)> Partitioned { get; } = [];

    internal List<(string Topic, string Group, string Member, long Generation, int Partition, long NextOffset)> Offsets { get; } = [];

    /// <summary>A message for the main log (queues, streams and MQTT subscribers).</summary>
    public Transaction Publish(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (envelope.Topic.StartsWith(ExchangeRegistry.QueuePrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException("Topics starting with '$q/' belong to the queues.", nameof(envelope));
        }

        Count(envelope.Payload.Length);
        Messages.Add(envelope);
        return this;
    }

    /// <summary>A message for a partitioned topic.</summary>
    public Transaction PublishToTopic(string topic, ReadOnlyMemory<byte> payload, string? key = null)
    {
        ArgumentNullException.ThrowIfNull(topic);
        Count(payload.Length);
        Partitioned.Add((topic, new MessageEnvelope(topic, payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), key)));
        return this;
    }

    /// <summary>A consumer group offset, with the same checks as <see cref="PartitionedTopic.Commit"/>.</summary>
    public Transaction CommitOffset(string topic, string group, string member, long generation, int partition, long nextOffset)
    {
        ArgumentNullException.ThrowIfNull(topic);
        Count(0);
        Offsets.Add((topic, group, member, generation, partition, nextOffset));
        return this;
    }

    /// <summary>Applies the transaction. With a producer id and sequence, a retry is not applied twice.</summary>
    public TransactionResult Commit(string? producerId = null, long sequence = 0)
    {
        if (_committed)
        {
            throw new InvalidOperationException("The transaction was already committed.");
        }

        var result = _broker.CommitTransaction(this, producerId, sequence);
        _committed = true;
        return result;
    }

    private void Count(int bytes)
    {
        if (Messages.Count + Partitioned.Count + Offsets.Count >= MaxOperations || (_bytes += bytes) > MaxBytes)
        {
            throw new ArgumentException("A transaction holds at most 1000 operations and 8 MiB.");
        }
    }
}

/// <summary>
/// The transaction coordinator: the whole transaction is written to a journal before it is applied, and a journal
/// found at start is applied again (each step is skipped when already done).
/// </summary>
public sealed partial class MacbethBroker
{
    private const int MaxTransactionProducers = 10_000;
    private readonly Dictionary<string, long> _transactionProducers = new(StringComparer.Ordinal);
    private bool _transactionFaulted;

    private string TransactionJournal => Path.Combine(_dataDirectory, "transaction.journal");

    private string TransactionProducerFile => Path.Combine(_dataDirectory, "transaction.producers");

    public Transaction BeginTransaction() => new(this);

    internal TransactionResult CommitTransaction(Transaction transaction, string? producerId, long sequence)
    {
        if (Replicator is not null)
        {
            if (producerId is not null)
            {
                if (!PartitionedTopic.IsValidName(producerId)) throw new ArgumentException("Bad producer id.", nameof(producerId));
                ArgumentOutOfRangeException.ThrowIfNegative(sequence);
            }

            return ReplicateTransaction(transaction, producerId, sequence);
        }

        var published = new List<MessageEnvelope>();
        TransactionResult result;
        lock (_gate)
        {
            ThrowIfDisposed();
            if (_transactionFaulted)
            {
                throw new IOException("A transaction was left half applied: restart the broker to complete it.");
            }

            if (producerId is not null)
            {
                if (!PartitionedTopic.IsValidName(producerId))
                {
                    throw new ArgumentException("Bad producer id.", nameof(producerId));
                }

                ArgumentOutOfRangeException.ThrowIfNegative(sequence);
                if (_transactionProducers.TryGetValue(producerId, out var last))
                {
                    if (sequence <= last)
                    {
                        return new TransactionResult(true, [], []);
                    }
                }
                else if (_transactionProducers.Count >= MaxTransactionProducers)
                {
                    throw new ArgumentException("Too many producers.", nameof(producerId));
                }
            }

            var topics = new SortedDictionary<string, PartitionedTopic>(StringComparer.Ordinal);
            foreach (var name in transaction.Partitioned.Select(p => p.Topic).Concat(transaction.Offsets.Select(o => o.Topic)))
            {
                topics[name] = (PartitionedTopic.IsValidName(name) ? OpenPartitioned(name) : null)
                    ?? throw new KeyNotFoundException($"Partitioned topic '{name}' does not exist.");
            }

            var held = new Stack<object>();
            try
            {
                foreach (var topic in topics.Values)
                {
                    Monitor.Enter(topic.Gate);
                    held.Push(topic.Gate);
                }

                using var main = _log.Hold();
                var journal = new StringBuilder();
                var offsets = new List<long>();
                var partitioned = new List<PublishedMessage>();
                var next = _log.NextOffset;
                foreach (var message in transaction.Messages)
                {
                    if (message.Topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal))
                    {
                        throw new ArgumentException("Topics starting with '$x/' belong to the exchanges.", nameof(transaction));
                    }

                    _log.Validate(message);
                    journal.Append(CultureInfo.InvariantCulture, $"L {next} {Fields(message)}\n");
                    offsets.Add(next++);
                }

                var ends = new Dictionary<(string, int), long>();
                foreach (var (name, message) in transaction.Partitioned)
                {
                    var topic = topics[name];
                    var partition = topic.PartitionFor(message);
                    topic.Log(partition).Validate(message);
                    var offset = ends.TryGetValue((name, partition), out var end) ? end : topic.Log(partition).NextOffset;
                    ends[(name, partition)] = offset + 1;
                    journal.Append(CultureInfo.InvariantCulture, $"P {partition} {offset} {Fields(message)}\n");
                    partitioned.Add(new PublishedMessage(partition, offset, false));
                }

                foreach (var o in transaction.Offsets)
                {
                    topics[o.Topic].CheckCommit(o.Group, o.Member, o.Generation, o.Partition, o.NextOffset);
                    journal.Append(CultureInfo.InvariantCulture, $"O {o.Topic} {o.Group} {o.Partition} {o.NextOffset}\n");
                }

                if (producerId is not null)
                {
                    journal.Append(CultureInfo.InvariantCulture, $"I {producerId} {sequence}\n");
                }

                var text = journal.ToString();
                PartitionedTopic.WriteAtomic(TransactionJournal, text);
                try
                {
                    ApplyJournal(text, published);
                }
                catch
                {
                    _transactionFaulted = true;
                    _log.Fault();
                    foreach (var topic in topics.Values)
                    {
                        for (var p = 0; p < topic.PartitionCount; p++) topic.Log(p).Fault();
                    }

                    throw;
                }

                File.Delete(TransactionJournal);
                result = new TransactionResult(false, offsets, partitioned);
            }
            finally
            {
                while (held.TryPop(out var gate)) Monitor.Exit(gate);
            }
        }

        foreach (var message in published)
        {
            MessagePublished?.Invoke(message);
        }

        return result;
    }

    private static string Fields(MessageEnvelope m) =>
        string.Create(CultureInfo.InvariantCulture, $"{m.TimestampMs} {Base64(m.Topic)} {(m.Key is null ? "-" : "=" + Base64(m.Key))} {Convert.ToBase64String(m.Payload.Span)}");

    private static string Base64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string Text(string base64) => Encoding.UTF8.GetString(Convert.FromBase64String(base64));

    private static MessageEnvelope Envelope(string[] f, int at) =>
        new(Text(f[at + 1]), Convert.FromBase64String(f[at + 3]), long.Parse(f[at], CultureInfo.InvariantCulture), f[at + 2] == "-" ? null : Text(f[at + 2][1..]));

    /// <summary>Does every step of a journal that is not done yet. Called with the broker and the topics locked, or at start.</summary>
    private void ApplyJournal(string journal, List<MessageEnvelope> published)
    {
        var lines = journal.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(l => l.Split(' ')).ToList();
        using (_log.Hold())
        {
            foreach (var f in lines.Where(f => f[0] == "L"))
            {
                if (_log.NextOffset <= long.Parse(f[1], CultureInfo.InvariantCulture))
                {
                    var message = Envelope(f, 2);
                    _log.AppendBuffered(message);
                    published.Add(message);
                }
            }

            _log.FlushHeld();
        }

        foreach (var f in lines.Where(f => f[0] == "P"))
        {
            var message = Envelope(f, 3);
            var log = OpenPartitioned(message.Topic)!.Log(int.Parse(f[1], CultureInfo.InvariantCulture));
            using (log.Hold())
            {
                if (log.NextOffset <= long.Parse(f[2], CultureInfo.InvariantCulture))
                {
                    log.AppendBuffered(message);
                    log.FlushHeld();
                }
            }
        }

        foreach (var f in lines.Where(f => f[0] == "O"))
        {
            OpenPartitioned(f[1])!.StoreOffset(f[2], int.Parse(f[3], CultureInfo.InvariantCulture), long.Parse(f[4], CultureInfo.InvariantCulture));
        }

        foreach (var f in lines.Where(f => f[0] == "I"))
        {
            _transactionProducers[f[1]] = long.Parse(f[2], CultureInfo.InvariantCulture);
            PartitionedTopic.WriteAtomic(TransactionProducerFile, string.Concat(_transactionProducers.Select(p => $"{p.Key} {p.Value}\n")));
        }
    }

    /// <summary>Completes a transaction interrupted by a crash. Run before anything else writes.</summary>
    private void RecoverTransactions()
    {
        if (File.Exists(TransactionProducerFile))
        {
            foreach (var line in File.ReadAllLines(TransactionProducerFile))
            {
                if (line.Split(' ') is [var id, var sequence])
                {
                    _transactionProducers[id] = long.Parse(sequence, CultureInfo.InvariantCulture);
                }
            }
        }

        if (File.Exists(TransactionJournal))
        {
            // The journal is renamed into place only when complete: it is all there.
            ApplyJournal(File.ReadAllText(TransactionJournal), []);
            File.Delete(TransactionJournal);
        }
    }
}
