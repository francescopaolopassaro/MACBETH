using Macbeth.Core.State;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Macbeth.Core;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;

namespace Macbeth.Protocol.Line;

public sealed partial class LineServer
{
    private const string GroupStream = "_line"; // the consumer groups of the main log
    private const int MaxBulk = 10_000_000;
    private const int MaxWaitMs = 30_000;

    // Deduplication keys and presence entries, in memory as in the Rust server.
    private readonly ConcurrentDictionary<string, long> _dedup = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, (long Until, byte[] Payload)> _presence = new(StringComparer.Ordinal);

    /// <summary>What a connection keeps between its lines.</summary>
    private sealed class Session
    {
        private double _perSecond;
        private double _burst;
        private double _tokens;
        private long _at;

        public Transaction? Transaction;

        /// <summary>Set by <c>LOGIN</c>: the ACL applies.</summary>
        public string? User;

        public void Limit(double perSecond, int burst) => (_perSecond, _burst, _tokens, _at) = (perSecond, burst, burst, Stopwatch.GetTimestamp());

        public void Unlimit() => _perSecond = 0;

        /// <summary>Over the limit of <c>RATE</c> the server waits instead of refusing.</summary>
        public async Task ThrottleAsync(string line, CancellationToken ct)
        {
            if (_perSecond <= 0 || line.StartsWith("RATE", StringComparison.OrdinalIgnoreCase)) return;
            while (true)
            {
                var now = Stopwatch.GetTimestamp();
                _tokens = Math.Min(_burst, _tokens + (Stopwatch.GetElapsedTime(_at, now).TotalSeconds * _perSecond));
                _at = now;
                if (_tokens >= 1) break;
                await Task.Delay(TimeSpan.FromSeconds(Math.Max(0.001, (1 - _tokens) / _perSecond)), ct).ConfigureAwait(false);
            }

            _tokens--;
        }
    }

    private static long Now => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private static bool Name(string name) => name.Length is >= 1 and <= 64 && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.');

    private static bool Topic(string topic) => TopicMatcher.IsValidTopicName(topic) && !ExchangeRegistry.IsReserved(topic);

    private static byte[]? Bytes(string base64)
    {
        var buffer = new byte[base64.Length];
        return Convert.TryFromBase64String(base64, buffer, out var length) ? buffer[..length] : null;
    }

    private static string? Text(string base64) => Bytes(base64) is { } bytes ? System.Text.Encoding.UTF8.GetString(bytes) : null;

    private static long? Number(string[] words, int i) =>
        i < words.Length && long.TryParse(words[i], NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;

    private static string Record(Storage.Log.LogRecord r) =>
        string.Create(CultureInfo.InvariantCulture, $"{r.Offset} {r.Envelope.TimestampMs} {r.Envelope.Topic} {Convert.ToBase64String(r.Envelope.Payload.Span)}");

    /// <summary>The log without what was published to an exchange or put into a queue: that belongs to the queues.</summary>
    private List<Storage.Log.LogRecord> ReadShown(long from, int max, string? user = null)
    {
        var shown = new List<Storage.Log.LogRecord>();
        while (shown.Count < max && _broker.Log.Read(from, 1000) is { Count: > 0 } batch)
        {
            shown.AddRange(batch.Where(r => !ExchangeRegistry.IsReserved(r.Envelope.Topic)
                && (user is null || Granted(user, Core.Security.AclAction.Subscribe, r.Envelope.Topic))).Take(max - shown.Count));
            from = batch[^1].Offset + 1;
        }

        return shown;
    }

    private static string OneLine(string message) => message.ReplaceLineEndings(" ");

    private async Task RunAsync(Session session, string line, LineReader lines, StreamWriter writer)
    {
        var words = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (words.Length == 0)
        {
            await writer.WriteLineAsync("ERR unknown command").ConfigureAwait(false);
            return;
        }

        var command = words[0].ToUpperInvariant();
        try
        {
            if (session.User is { } user && !Permitted(user, command, words))
            {
                await writer.WriteLineAsync("ERR not allowed").ConfigureAwait(false);
                return;
            }

            if (command == "BULK")
            {
                await BulkAsync(words, lines, writer).ConfigureAwait(false);
                return;
            }

            var reply = new List<string>();
            await ExecuteAsync(session, command, words, reply).ConfigureAwait(false);
            foreach (var text in reply) await writer.WriteLineAsync(text).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ArgumentException or KeyNotFoundException or InvalidOperationException or NotSupportedException
            or NotLeaderException or TimeoutException)
        {
            await writer.WriteLineAsync(ex switch
            {
                NotLeaderException notLeader => "ERR not leader " + (notLeader.Leader ?? "-"),
                TimeoutException => "ERR timeout: the command may or may not be committed",
                PartitionNotAssignedException => "ERR partition not assigned",
                GroupRebalanceException => "ERR rebalance",
                // The same words as the Rust server, for the cases a client may tell apart.
                KeyNotFoundException when ex.Message.StartsWith("Queue ", StringComparison.Ordinal) => "ERR no such queue",
                KeyNotFoundException when ex.Message.StartsWith("Exchange ", StringComparison.Ordinal) => "ERR no such exchange",
                ArgumentException when ex.Message.StartsWith("The exchange exists with another type", StringComparison.Ordinal) => "ERR the exchange exists with another type",
                ArgumentException argument => "ERR " + OneLine(argument.ParamName is null ? ex.Message : ex.Message.Replace($" (Parameter '{argument.ParamName}')", string.Empty, StringComparison.Ordinal)),
                _ => "ERR " + OneLine(ex.Message),
            }).ConfigureAwait(false);
        }
    }

    private async Task BulkAsync(string[] words, LineReader lines, StreamWriter writer)
    {
        if (words.Length != 3 || Number(words, 2) is not { } count || count > MaxBulk)
        {
            await writer.WriteLineAsync($"ERR usage: BULK <topic> <count (max {MaxBulk})>").ConfigureAwait(false);
            return;
        }

        var topic = words[1];
        if (!Topic(topic))
        {
            for (var i = 0; i < count; i++)
            {
                if (await lines.ReadAsync(_stop.Token).ConfigureAwait(false) is null) break;
            }

            await writer.WriteLineAsync("ERR bad topic").ConfigureAwait(false);
            return;
        }

        await writer.WriteLineAsync("READY").ConfigureAwait(false);
        await writer.FlushAsync(_stop.Token).ConfigureAwait(false);
        var batch = new List<MessageEnvelope>(1000);
        long stored = 0, rejected = 0, first = -1, last = -1;
        string? failure = null;
        void Store()
        {
            if (batch.Count == 0 || failure is not null) return;
            try
            {
                var offsets = _broker.PublishBatch(batch);
                if (first < 0) first = offsets.First;
                last = offsets.Last;
                stored += batch.Count;
            }
            catch (Exception ex) when (ex is NotLeaderException or TimeoutException or ArgumentException)
            {
                failure = ex is NotLeaderException n ? "ERR not leader " + (n.Leader ?? "-") : "ERR " + OneLine(ex.Message);
            }

            batch.Clear();
        }

        for (var i = 0; i < count; i++)
        {
            if (await lines.ReadAsync(_stop.Token).ConfigureAwait(false) is not { } text) break;
            if (Bytes(text.Trim()) is { } payload) batch.Add(new MessageEnvelope(topic, payload, Now));
            else rejected++;
            if ((i + 1) % 1000 == 0)
            {
                Store();
                await writer.WriteLineAsync($"PROGRESS {i + 1}").ConfigureAwait(false);
                await writer.FlushAsync(_stop.Token).ConfigureAwait(false);
            }
        }

        Store();
        await writer.WriteLineAsync(failure ?? $"OK {stored} {rejected} {first} {last}").ConfigureAwait(false);
    }

    private QueueLeaseEngine? Queue(string name) => Name(name) ? _broker.GetQueue(name) : null;

    /// <summary>Created by the first commit; reading before that must work on every node of a cluster.</summary>
    private long Committed(string group) => _broker.GetStream(GroupStream)?.GetCommitted(group) ?? _broker.Log.EarliestOffset;

    private ILockStore? Locks() => _options.Locks ?? (_broker.Cluster is null ? null : _broker.ClusterLocks);

    private async Task ExecuteAsync(Session session, string command, string[] w, List<string> reply)
    {
        void Ok(object? value = null) => reply.Add(value is null ? "OK" : string.Create(CultureInfo.InvariantCulture, $"OK {value}"));
        void Err(string why) => reply.Add("ERR " + why);
        string At(int i) => i < w.Length ? w[i] : string.Empty;

        switch (command)
        {
            case "PING":
                reply.Add("PONG");
                break;

            case "LOCK":
            {
                var wait = 0L;
                if (w.Length is not (5 or 6) || !long.TryParse(At(4), NumberStyles.None, CultureInfo.InvariantCulture, out var ttl) || ttl is < 1 or > 1_000_000_000_000
                    || (w.Length == 6 && (!long.TryParse(At(5), NumberStyles.None, CultureInfo.InvariantCulture, out wait) || wait > LockWaiting.MaxWait.TotalMilliseconds)))
                {
                    Err("usage: LOCK <tenant> <name> <owner> <ttlMs> [waitMs, at most 60000]");
                    break;
                }

                if (Locks() is not { } locks)
                {
                    Err("there is no lock store");
                }
                else if (await locks.LockAsync(At(1), At(2), At(3), TimeSpan.FromMilliseconds(ttl), TimeSpan.FromMilliseconds(wait), _stop.Token).ConfigureAwait(false) is { } token)
                {
                    Ok(token);
                }
                else
                {
                    reply.Add("BUSY");
                }

                break;
            }

            case "UNLOCK":
                if (w.Length != 4) Err("usage: UNLOCK <tenant> <name> <owner>");
                else if (Locks() is not { } store) Err("there is no lock store");
                else if (await store.UnlockAsync(At(1), At(2), At(3), _stop.Token).ConfigureAwait(false)) Ok();
                else Err("not held");
                break;

            case "RATE":
                if (At(1).Equals("OFF", StringComparison.OrdinalIgnoreCase))
                {
                    session.Unlimit();
                    Ok("off");
                }
                else if (double.TryParse(At(1), NumberStyles.Float, CultureInfo.InvariantCulture, out var perSecond) && perSecond > 0 && double.IsFinite(perSecond)
                    && Number(w, 2) is { } burst and >= 1 and <= int.MaxValue)
                {
                    session.Limit(perSecond, (int)burst);
                    Ok($"{At(1)} {burst}");
                }
                else Err("usage: RATE <per second> <burst> | RATE OFF");

                break;

            case "PUB":
                if (w.Length == 3 && Topic(w[1]) && Bytes(w[2]) is { } published) Ok(_broker.Publish(new MessageEnvelope(w[1], published, Now)));
                else Err("bad topic or payload");
                break;

            case "READ":
            {
                long from;
                var max = 1;
                if (At(1).Equals("AT", StringComparison.OrdinalIgnoreCase))
                {
                    if (Number(w, 2) is not { } time)
                    {
                        Err("usage: READ AT <timestamp ms> <max>");
                        break;
                    }

                    max = 3;
                    if (_broker.Log.FindOffsetByTimestamp(time) is not { } at)
                    {
                        reply.Add("END");
                        break;
                    }

                    from = at;
                }
                else
                {
                    from = Number(w, 1) ?? 0;
                    max = 2;
                }

                reply.AddRange(ReadShown(from, (int)Math.Min(Number(w, max) ?? 100, 10_000), session.User).Select(Record));
                reply.Add("END");
                break;
            }

            case "QCREATE" or "QSET":
                CreateQueue(w, reply);
                break;

            case "QPUB":
            {
                if (Number(w, 4) is not (null or <= 9) || (w.Length > 4 && Number(w, 4) is null))
                {
                    Err("bad priority");
                    break;
                }

                if (w.Length < 4 || !Topic(w[2]) || Bytes(w[3]) is not { } payload) Err("bad topic or payload");
                else if (Queue(w[1]) is not { } queue) Err("no such queue");
                else
                {
                    try
                    {
                        Ok(queue.EnqueueWithPriority(new MessageEnvelope(w[2], payload, Now), (int)(Number(w, 4) ?? 0)));
                    }
                    catch (QueueFullException)
                    {
                        Err("queue full");
                    }
                }

                break;
            }

            case "QDEQ":
            {
                if (Queue(At(1)) is not { } queue)
                {
                    Err("no such queue");
                    break;
                }

                // QDEQ <queue> <max> [wait ms] [lease ms]
                var max = (int)Math.Clamp(Number(w, 2) ?? 1, 0, 1000);
                var wait = TimeSpan.FromMilliseconds(Math.Min(Number(w, 3) ?? 0, MaxWaitMs));
                TimeSpan? lease = Number(w, 4) is > 0 and var ms ? TimeSpan.FromMilliseconds(Math.Min(ms, 315_360_000_000L)) : null;
                if (max == 0) queue.CatchUp(); // only what is due
                IReadOnlyList<Lease> leases = max == 0 ? []
                    : wait > TimeSpan.Zero ? await queue.DequeueAsync(max, wait, lease, _stop.Token).ConfigureAwait(false)
                    : queue.Dequeue(max, lease);
                reply.AddRange(leases.Select(l => string.Create(CultureInfo.InvariantCulture,
                    $"L {l.Token} {l.Offset} {l.Attempt} {l.Message.Topic} {Convert.ToBase64String(QueuedPayload.Body(l.Message.Payload).Span)}")));
                reply.Add("END");
                break;
            }

            case "QACK":
                if (Queue(At(1)) is { } acked) Ok(acked.Ack(At(2)) ? 1 : 0);
                else Err("no such queue");
                break;

            case "QNACK":
                if (Queue(At(1)) is { } nacked) Ok(nacked.Nack(At(2), TimeSpan.FromMilliseconds(Math.Min(Number(w, 3) ?? 0, int.MaxValue))) ? 1 : 0);
                else Err("no such queue");
                break;

            case "QSTATS":
            {
                if (Queue(At(1)) is not { } queue)
                {
                    Err("no such queue");
                    break;
                }

                queue.CatchUp();
                var s = queue.Stats();
                reply.Add($"STATS ready={s.Ready} delayed={s.Delayed} leased={s.InFlight} dead={_broker.DeadLetterCount(w[1])}");
                break;
            }

            case "QREPLAY":
                if (Queue(At(1)) is not null) Ok(_broker.ReplayDeadLetters(w[1], (int)Math.Min(Number(w, 2) ?? 1000, 10_000)));
                else Err("no such queue");
                break;

            case "GREAD":
            {
                if (!PartitionedTopic.IsValidName(At(1)))
                {
                    Err("bad group name");
                    break;
                }

                var from = Committed(w[1]);
                reply.AddRange(ReadShown(from, (int)Math.Min(Number(w, 2) ?? 100, 10_000)).Select(Record));
                reply.Add("END");
                break;
            }

            case "GCOMMIT":
                if (!PartitionedTopic.IsValidName(At(1)) || Number(w, 2) is not { } next) Err("bad group or offset");
                else if (next > _broker.Log.NextOffset) Err("offset beyond the end of the log");
                else
                {
                    (_broker.GetStream(GroupStream) ?? _broker.CreateStream(GroupStream)).Commit(w[1], next);
                    Ok(next);
                }

                break;

            case "GLAG":
                if (!PartitionedTopic.IsValidName(At(1))) Err("bad group name");
                else reply.Add($"LAG {_broker.GetStream(GroupStream)?.Lag(w[1]) ?? _broker.Log.NextOffset - _broker.Log.EarliestOffset}");
                break;

            case "GROUPS":
                reply.AddRange((_broker.GetStream(GroupStream)?.ListGroups() ?? []).Select(g => "GROUP " + g));
                reply.Add("END");
                break;

            case "DEDUP":
            {
                if (!Name(At(1)) || Number(w, 2) is not { } ttl)
                {
                    Err("usage: DEDUP <key> <ttl ms>");
                    break;
                }

                var now = Now;
                if (_dedup.Count > 100_000)
                {
                    foreach (var (key, until) in _dedup) if (until <= now) _dedup.TryRemove(key, out _);
                }

                var fresh = !_dedup.TryGetValue(w[1], out var expires) || expires <= now;
                if (fresh) _dedup[w[1]] = now + Math.Min(ttl, long.MaxValue - now);
                Ok(fresh ? 1 : 0);
                break;
            }

            case "PRESENCE":
                Presence(w, reply);
                break;

            case "XDECLARE":
                if (w.Length == 3 && Enum.TryParse<ExchangeType>(w[2], ignoreCase: true, out var kind) && Enum.IsDefined(kind) && !char.IsAsciiDigit(w[2][0]))
                {
                    _broker.DeclareExchange(w[1], kind);
                    Ok();
                }
                else Err("bad exchange name or type");

                break;

            case "XBIND":
                if (w.Length != 4) Err("usage");
                else
                {
                    _broker.Bind(w[1], w[2], w[3]);
                    Ok();
                }

                break;

            case "XUNBIND":
                if (w.Length != 4) Err("usage");
                else Ok(_broker.Unbind(w[1], w[2], w[3]) ? 1 : 0);
                break;

            case "XPUB":
                if (w.Length is not (4 or 5)) Err("usage");
                else if (w.Length == 5 && Number(w, 4) is not (>= 0 and <= 9)) Err("bad priority");
                else if (Bytes(w[3]) is { } routed) Ok(_broker.PublishToExchange(w[1], w[2], routed, priority: (int)(Number(w, 4) ?? 0)));
                else Err("bad payload");
                break;

            case "PCREATE":
                if (Number(w, 2) is { } partitions and <= PartitionedTopic.MaxPartitions && w.Length == 3) Ok(_broker.CreatePartitionedTopic(w[1], (int)partitions).PartitionCount);
                else Err("usage: PCREATE <topic> <partitions>");
                break;

            case "PPUB" or "PJOIN" or "PBEAT" or "PLEAVE" or "PPOLL" or "PCOMMIT" or "PLAG" or "PCOMPACT" or "PGROW":
                await PartitionAsync(command, w, reply).ConfigureAwait(false);
                break;

            case "TBEGIN" or "TPUB" or "TPPUB" or "TOFFSET" or "TCOMMIT" or "TABORT":
                Transactions(session, command, w, reply);
                break;

            case "CLUSTER":
                Cluster(w, reply);
                break;

            case "RETAIN":
                if (w.Length != 3 || Number(w, 2) is not { } limit || At(1).ToUpperInvariant() is not ("BYTES" or "AGE")) Err("usage: RETAIN BYTES <n> | RETAIN AGE <ms>");
                else if (At(1).ToUpperInvariant() == "BYTES") Ok(_broker.Retain(limit, null));
                else Ok(_broker.Retain(null, TimeSpan.FromMilliseconds(Math.Min(limit, 315_360_000_000L))));
                break;

            case "COMPACT":
            {
                var (before, after) = _broker.CompactLog();
                reply.Add(string.Create(CultureInfo.InvariantCulture, $"OK {before} {after}"));
                break;
            }

            default:
                Err("unknown command");
                break;
        }
    }

    private void CreateQueue(string[] w, List<string> reply)
    {
        var change = w[0].Equals("QSET", StringComparison.OrdinalIgnoreCase);
        var usage = $"ERR usage: {w[0].ToUpperInvariant()} <queue> <max deliveries> <lease ms> [dead-letter topic] [ttl=<ms>] [max=<messages>] [overflow=drop|reject]";
        var options = new QueueOptions();
        if (w.Length < 4 || !Name(w[1]) || Number(w, 2) is not ({ } deliveries and >= 1 and <= int.MaxValue) || Number(w, 3) is not ({ } lease and >= 1 and <= int.MaxValue))
        {
            reply.Add(usage);
            return;
        }

        foreach (var field in w.Skip(4))
        {
            if (field.StartsWith("ttl=", StringComparison.Ordinal) && long.TryParse(field.AsSpan(4), NumberStyles.None, CultureInfo.InvariantCulture, out var ttl) && ttl is > 0 and <= 315_360_000_000)
            {
                options = options with { MessageTtl = TimeSpan.FromMilliseconds(ttl) };
            }
            else if (field.StartsWith("max=", StringComparison.Ordinal) && int.TryParse(field.AsSpan(4), NumberStyles.None, CultureInfo.InvariantCulture, out var length) && length > 0)
            {
                options = options with { MaxLength = length };
            }
            else if (field is "overflow=reject" or "overflow=drop")
            {
                options = options with { RejectWhenFull = field == "overflow=reject" };
            }
            else if (!field.Contains('=') && options.DeadLetterTopic is null && Topic(field))
            {
                options = options with { DeadLetterTopic = field };
            }
            else
            {
                reply.Add(usage);
                return;
            }
        }

        if (options is { RejectWhenFull: true, MaxLength: null })
        {
            reply.Add(usage);
            return;
        }

        options = options with { MaxDeliveries = (int)deliveries, DefaultLeaseDuration = TimeSpan.FromMilliseconds(lease) };
        if (change)
        {
            reply.Add(_broker.SetQueueOptions(w[1], options) ? "OK" : "ERR no such queue");
            return;
        }

        if (_broker.GetQueue(w[1]) is not null)
        {
            reply.Add("OK exists");
            return;
        }

        // As in the Rust server, a queue of this protocol gets only what is put in it or routed to it by an exchange.
        _broker.CreateQueue(w[1], [new RoutingRule(ExchangeType.Direct, string.Empty)],
            options with { FromNow = true });
        reply.Add("OK created");
    }

    private void Presence(string[] w, List<string> reply)
    {
        var now = Now;
        var sub = w.Length > 1 ? w[1].ToUpperInvariant() : string.Empty;
        var id = w.Length > 2 ? w[2] : string.Empty;
        switch (sub)
        {
            case "SET" when w.Length == 5 && Name(id) && Number(w, 3) is { } ttl && Bytes(w[4]) is { } payload:
                _presence[id] = (now + Math.Min(ttl, long.MaxValue - now), payload);
                reply.Add("OK");
                break;
            case "SET":
                reply.Add("ERR usage: PRESENCE SET <id> <ttl ms> <base64>");
                break;
            case "GET":
                reply.Add(_presence.TryGetValue(id, out var entry) && entry.Until > now ? "PRESENT " + Convert.ToBase64String(entry.Payload) : "ABSENT");
                break;
            case "LIST":
                foreach (var (key, value) in _presence.OrderBy(p => p.Key, StringComparer.Ordinal))
                {
                    if (value.Until > now) reply.Add($"P {key} {Convert.ToBase64String(value.Payload)}");
                    else _presence.TryRemove(key, out _);
                }

                reply.Add("END");
                break;
            case "CLEAR":
                reply.Add(_presence.TryRemove(id, out var gone) && gone.Until > now ? "OK 1" : "OK 0");
                break;
            default:
                reply.Add("ERR usage: PRESENCE SET|GET|LIST|CLEAR");
                break;
        }
    }

    private async Task PartitionAsync(string command, string[] w, List<string> reply)
    {
        static string Assignment(GroupAssignment a) =>
            string.Create(CultureInfo.InvariantCulture, $"OK {a.Generation} {(a.Partitions.Count == 0 ? "-" : string.Join(',', a.Partitions))}");

        if (w.Length < 2 || _broker.GetPartitionedTopic(w[1]) is not { } topic)
        {
            reply.Add("ERR no such topic");
            return;
        }

        switch (command, w.Length)
        {
            case ("PPUB", 4 or 6):
            {
                var key = w[2] == "-" ? null : Text(w[2]);
                if (w[2] != "-" && key is null)
                {
                    reply.Add("ERR bad key");
                    return;
                }

                if (Bytes(w[3]) is not { } payload)
                {
                    reply.Add("ERR bad payload");
                    return;
                }

                if (w.Length == 6 && Number(w, 5) is null)
                {
                    reply.Add("ERR bad sequence");
                    return;
                }

                var stored = topic.Publish(new MessageEnvelope(w[1], payload, Now, key), w.Length == 6 ? w[4] : null, Number(w, 5) ?? 0);
                reply.Add(string.Create(CultureInfo.InvariantCulture, $"{(stored.Duplicate ? "DUP" : "OK")} {stored.Partition} {stored.Offset}"));
                break;
            }

            case ("PJOIN", 4 or 5):
                var session = TimeSpan.FromMilliseconds(Math.Clamp(Number(w, 4) ?? 30_000, 1, 3_600_000));
                reply.Add(Assignment(topic.Join(w[2], w[3], session)));
                break;
            case ("PBEAT", 4):
                reply.Add(Assignment(topic.Heartbeat(w[2], w[3])));
                break;
            case ("PLEAVE", 4):
                topic.Leave(w[2], w[3]);
                reply.Add("OK");
                break;
            case ("PGROW", 3) when Number(w, 2) is { } grown and <= PartitionedTopic.MaxPartitions:
                topic.AddPartitions((int)grown);
                reply.Add($"OK {topic.PartitionCount}");
                break;
            case ("PPOLL", 6 or 7) when Number(w, 4) is { } generation && Number(w, 5) is { } max:
            {
                var wait = TimeSpan.FromMilliseconds(Math.Min(Number(w, 6) ?? 0, MaxWaitMs));
                var records = await topic.PollAsync(w[2], w[3], generation, (int)Math.Min(max, 10_000), wait, _stop.Token).ConfigureAwait(false);
                reply.AddRange(records.Select(r => string.Create(CultureInfo.InvariantCulture,
                    $"R {r.Partition} {r.Record.Offset} {r.Record.Envelope.TimestampMs} {(r.Record.Envelope.Key is { } k ? Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(k)) : "-")} {Convert.ToBase64String(r.Record.Envelope.Payload.Span)}")));
                reply.Add("END");
                break;
            }

            case ("PCOMMIT", 7) when Number(w, 4) is { } generation && Number(w, 5) is { } partition and <= int.MaxValue && Number(w, 6) is { } next:
                topic.Commit(w[2], w[3], generation, (int)partition, next);
                reply.Add("OK");
                break;
            case ("PLAG", 3):
                reply.Add($"OK {topic.Lag(w[2])}");
                break;
            case ("PCOMPACT", 2):
                topic.Compact();
                reply.Add("OK");
                break;
            default:
                reply.Add("ERR usage");
                break;
        }
    }

    private void Transactions(Session session, string command, string[] w, List<string> reply)
    {
        if (command == "TBEGIN")
        {
            if (session.Transaction is not null) reply.Add("ERR a transaction is already open");
            else
            {
                session.Transaction = _broker.BeginTransaction();
                reply.Add("OK");
            }

            return;
        }

        if (session.Transaction is not { } transaction)
        {
            reply.Add("ERR no transaction");
            return;
        }

        switch (command, w.Length)
        {
            case ("TABORT", _):
                session.Transaction = null;
                reply.Add("OK");
                break;
            case ("TPUB", 3) when Topic(w[1]) && Bytes(w[2]) is { } payload:
                transaction.Publish(new MessageEnvelope(w[1], payload, Now));
                reply.Add("OK");
                break;
            case ("TPPUB", 4) when Bytes(w[3]) is { } payload && (w[2] == "-" || Text(w[2]) is not null):
                transaction.PublishToTopic(w[1], payload, w[2] == "-" ? null : Text(w[2]));
                reply.Add("OK");
                break;
            case ("TOFFSET", 7) when Number(w, 4) is { } generation && Number(w, 5) is { } partition and <= int.MaxValue && Number(w, 6) is { } next:
                transaction.CommitOffset(w[1], w[2], w[3], generation, (int)partition, next);
                reply.Add("OK");
                break;
            case ("TCOMMIT", 1 or 3):
                if (w.Length == 3 && Number(w, 2) is null)
                {
                    reply.Add("ERR bad sequence");
                    break;
                }

                session.Transaction = null;
                var result = transaction.Commit(w.Length == 3 ? w[1] : null, Number(w, 2) ?? 0);
                static string Join(IEnumerable<string> items) => string.Join(',', items) is { Length: > 0 } text ? text : "-";
                reply.Add(result.Duplicate
                    ? "DUP"
                    : $"OK {Join(result.Offsets.Select(o => o.ToString(CultureInfo.InvariantCulture)))} {Join(result.Partitioned.Select(p => string.Create(CultureInfo.InvariantCulture, $"{p.Partition}:{p.Offset}")))}");
                break;
            default:
                reply.Add("ERR bad message or usage");
                break;
        }
    }

    private void Cluster(string[] w, List<string> reply)
    {
        if (_broker.Cluster is not { } node)
        {
            reply.Add("ERR not a cluster node");
            return;
        }

        switch (w.Length > 1 ? w[1].ToUpperInvariant() : string.Empty, w.Length)
        {
            case (_, 1):
                reply.Add($"OK {node.NodeId} {node.Role.ToString().ToLowerInvariant()} {node.Term} {node.Leader ?? "-"} {_broker.Log.NextOffset}");
                break;
            case ("MEMBERS", 2):
                reply.Add("OK " + string.Join(',', node.Members));
                break;
            case ("ADD", 4):
                node.AddNode(w[2], w[3]);
                reply.Add("OK");
                break;
            case ("REMOVE", 3):
                node.RemoveNode(w[2]);
                reply.Add("OK");
                break;
            case ("PARTITIONS", 3):
                if (_broker.GetPartitionedTopic(w[2]) is not { } topic) reply.Add("ERR no such topic");
                else reply.Add("OK " + string.Join(',', Enumerable.Range(0, topic.PartitionCount).Select(p => node.PartitionLeader(w[2], p) ?? "-")));
                break;
            default:
                reply.Add("ERR usage: CLUSTER [MEMBERS | ADD <node> <host:port> | REMOVE <node> | PARTITIONS <topic>]");
                break;
        }
    }
}
