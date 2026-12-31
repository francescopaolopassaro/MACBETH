using System.Globalization;
using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Core.Security;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>
/// Queues, exchanges and streams of a cluster that mixes .NET and Rust nodes (<see cref="BrokerOptions.Portable"/>).
/// The replicated commands are those of the Rust server, <c>RS &lt;time&gt; &lt;line of the line protocol&gt;</c> and
/// <c>AQ &lt;time&gt; &lt;operation&gt;</c>, and they are applied with the rules of the Rust server: queues hold copies
/// (<see cref="PortableQueue"/>), and the main log gets only plain publishes and dead-letter copies, so offsets are the
/// same on every node. A queue rule is a binding to the exchange <c>http.&lt;type&gt;</c>. Parsing follows the Rust
/// server, also where .NET would be more lenient.
/// </summary>
public sealed partial class MacbethBroker
{
    private const string LineGroups = "_line";
    private const long HeldLeaseMs = 315_360_000_000; // a lease kept by a connection, as in the Rust AMQP server
    private static readonly string[] RuleExchanges = ["http.direct", "http.topic", "http.fanout", "http.headers", "http.words"];
    private static readonly string[] ExchangeKinds = ["direct", "topic", "fanout", "headers", "words"];

    private readonly Dictionary<string, PortableQueue> _portable = new(StringComparer.Ordinal);
    private List<MessageEnvelope> _toFeed = [];

    /// <summary>False also while queues made without <see cref="BrokerOptions.Portable"/> wait to be converted.</summary>
    internal bool Portable => _options.Portable && _queues.Count == _portable.Count;

    internal bool PortableConfigured => _options.Portable;

    /// <summary>
    /// Turns the queues made before <see cref="BrokerOptions.Portable"/> was set into queues that Rust nodes can share.
    /// Ask the leader, once, after every .NET node runs with Portable and before the first Rust node joins. Messages,
    /// leases and dead letters are kept. Returns how many queues were converted.
    /// </summary>
    public int ConvertQueues()
    {
        var cluster = Cluster ?? throw new InvalidOperationException("Only the queues of a cluster are converted.");
        if (!_options.Portable) throw new InvalidOperationException("Set Portable on every .NET node first.");
        if (cluster.IsMixed) throw new InvalidOperationException("Some .NET node of this cluster lacks Portable: set it on every .NET node first.");
        lock (_gate)
        {
            if (_queues.Keys.FirstOrDefault(name => !IsLineWord(name)) is { } bad)
            {
                throw new InvalidOperationException($"Queue '{bad}' has a space in its name, which the other implementation cannot say: empty and delete it first.");
            }
        }

        return (int)cluster.Execute(string.Create(CultureInfo.InvariantCulture, $"CV {DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}"))!;
    }

    private int ApplyConversion(string[] f)
    {
        Replicating.Time = long.Parse(f[1], CultureInfo.InvariantCulture);
        lock (_gate)
        {
            var native = _queues.Where(q => !_portable.ContainsKey(q.Key)).OrderBy(q => q.Key, StringComparer.Ordinal).ToList();
            foreach (var (name, queue) in native)
            {
                IReadOnlyList<LogRecord> dead = [];
                if (_deadLetterLogs.TryGetValue(name, out var log))
                {
                    var from = Math.Max(ReplayedUnlocked(name), log.EarliestOffset);
                    dead = log.Read(from, (int)Math.Min(int.MaxValue, Math.Max(1, log.NextOffset - from)));
                }

                var core = queue.ToPortable(dead);
                var rules = queue.Rules;
                queue.Dispose();
                // The files stay: a restart from an older snapshot converts them again.
                if (_deadLetterLogs.Remove(name, out log)) log.Dispose();
                _portable[name] = core;
                _queues[name] = new QueueLeaseEngine(name, core, this);
                foreach (var (exchange, kind, pattern) in Bindings(rules.Count == 0 ? null : rules))
                {
                    Declare(exchange, kind);
                    BindHere(exchange, name, pattern);
                }
            }

            SaveDefinitions();
            return native.Count;
        }
    }

    internal object PortableGate => _gate;

    // ---- from a .NET operation to the commands both implementations apply ----

    private static string B64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static bool IsLineWord(string text) => text.Length > 0 && !text.Any(c => char.IsWhiteSpace(c) || char.IsControl(c));

    private static bool IsLineQueueName(string name) => name.Length is >= 1 and <= 64 && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.');

    private T Propose<T>(string kind, string command) =>
        (T)Cluster!.Execute(string.Create(CultureInfo.InvariantCulture, $"{kind} {DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()} {command}"))!;

    private T ReplicatePortable<T>(string operation, string?[] a)
    {
        long Long(int i) => long.Parse(a[i]!, CultureInfo.InvariantCulture);
        object Run(string kind, string command) => Propose<object>(kind, command);
        object result = operation switch
        {
            "queue.create" => ProposeQueue(a[0]!, JsonSerializer.Deserialize<List<RoutingRule>>(a[1]!), JsonSerializer.Deserialize<QueueOptions>(a[2]!)!),
            "queue.options" => ProposeOptions(a[0]!, JsonSerializer.Deserialize<QueueOptions>(a[1]!)!),
            "queue.enqueue" => ProposeEnqueue(a[0]!, (int)Long(1), a[2]!, a[3]!, a[5]),
            "queue.dequeue" => ProposeDequeue(a[0]!, (int)Long(1), a[2] is null ? null : (long)TimeSpan.FromTicks(Long(2)).TotalMilliseconds),
            "queue.ack" => IsLineWord(a[1]!) && Propose<bool>(IsLineQueueName(a[0]!) ? "RS" : "AQ", (IsLineQueueName(a[0]!) ? "QACK " : "ack ") + $"{a[0]} {a[1]}"),
            "queue.nack" => IsLineWord(a[1]!) && Run("RS", string.Create(CultureInfo.InvariantCulture,
                $"QNACK {a[0]} {a[1]} {Math.Max(0, (long)TimeSpan.FromTicks(Long(2)).TotalMilliseconds)}")) is true,
            "queue.reject" => IsLineWord(a[1]!) && Run("AQ", $"reject {a[0]} {a[1]}") is true,
            "queue.purge" => Run("AQ", $"purge {a[0]}"),
            "queue.catchup" => true, // nothing waits to be taken in: publishing puts the copy in the queue
            "queue.expire" => Run("AQ", $"lease {a[0]} 0") is not null,
            "queue.release" => Run("AQ", $"release {a[0]}"),
            "queue.delete" => Run("AQ", $"delete {a[0]}"),
            "queue.deadletters.drop" => ProposeDrop(a[0]!, Long(1)),
            "queue.replay" => Run("RS", $"QREPLAY {a[0]} {a[1]}"),
            "exchange.declare" => Run("AQ", $"xdeclare {a[0]} {((ExchangeType)Long(1)).ToString().ToLowerInvariant()}"),
            "exchange.delete" => Run("AQ", $"xdelete {a[0]}"),
            "exchange.bind" => Run("AQ", $"xbind {a[0]} {a[1]} {B64(a[2]!)}"),
            "exchange.unbind" => Run("AQ", $"xunbind {a[0]} {a[1]} {B64(a[2]!)}"),
            "exchange.publish" => ProposeExchangePublish(a[0]!, a[1]!, a[2]!, a[3], a.Length > 4 ? (int)Long(4) : 0),
            "retain" => Run("AQ", $"retain {a[2]} {B64(a[0]!)} {Optional(a[3])} {a[1]}" + (a.Length > 5 ? " " + a[5] : "")),
            "stream.create" => ProposeStream(a[0]!, JsonSerializer.Deserialize<List<RoutingRule>>(a[1]!) ?? []),
            "stream.commit" => Run("AQ", $"commit {a[0]} {a[1]} {a[2]}"),
            "acl.add" => Run("AQ", $"acl + {B64(a[0]!)} {a[1]} {B64(a[2]!)} {a[3]}") is not null,
            "acl.remove" => Run("AQ", $"acl - {B64(a[0]!)} {a[1]} {B64(a[2]!)} 0"),
            _ => throw new NotSupportedException($"'{operation}' is not available in a cluster that mixes .NET and Rust nodes."),
        };
        return (T)result;
    }

    private static string Optional(string? text) => text is null ? "-" : B64(text);

    private static (string Exchange, string Kind, string Pattern) Binding(RoutingRule rule)
    {
        if (rule.Pattern.AsSpan().IndexOfAny('\n', '\r') >= 0) throw new ArgumentException("A rule has no line breaks.");
        var kind = rule.Type.ToString().ToLowerInvariant();
        return ("http." + kind, kind, rule.Type == ExchangeType.Fanout && rule.Pattern.Length == 0 ? "all" : rule.Pattern);
    }

    /// <summary>The bindings that stand for the rules of a queue: without rules it takes every publish.</summary>
    private static List<(string Exchange, string Kind, string Pattern)> Bindings(IReadOnlyList<RoutingRule>? rules) =>
        rules is not { Count: > 0 }
            ? [("http.fanout", "fanout", "all")]
            // A direct rule with no topic takes none (the line protocol makes it).
            : rules.Where(r => r is not { Type: ExchangeType.Direct, Pattern: "" }).Select(Binding).ToList();

    private QueueLeaseEngine ProposeQueue(string name, List<RoutingRule>? rules, QueueOptions options)
    {
        if (GetQueue(name) is { } existing) return existing;
        if (!IsLineWord(name)) throw new ArgumentException("In a cluster that mixes .NET and Rust nodes a queue name has no spaces.", nameof(name));
        var ttl = options.MessageTtl is { } t ? ((long)t.TotalMilliseconds).ToString(CultureInfo.InvariantCulture) : "-";
        var length = (options.RejectWhenFull ? "!" : "") + (options.MaxLength?.ToString(CultureInfo.InvariantCulture) ?? "-");
        var bound = string.Concat(Bindings(rules).Select(b => $" {b.Exchange}:{b.Kind}:{B64(b.Pattern)}"));
        // One command: the queue is never there without its bindings.
        return Propose<QueueLeaseEngine>("AQ", string.Create(CultureInfo.InvariantCulture,
            $"queue {name} {ttl} {length} {options.MaxDeliveries} {(long)options.DefaultLeaseDuration.TotalMilliseconds} {Optional(options.DeadLetterTopic)} {Optional(options.ClientData)}{bound}"));
    }

    private bool ProposeOptions(string name, QueueOptions options)
    {
        if (GetQueue(name) is null) return false;
        if (!IsLineQueueName(name) || (options.DeadLetterTopic is { } dead && !IsLineWord(dead)))
        {
            throw new ArgumentException("In a cluster that mixes .NET and Rust nodes these names have no spaces.");
        }

        var words = string.Create(CultureInfo.InvariantCulture, $"QSET {name} {options.MaxDeliveries} {(long)options.DefaultLeaseDuration.TotalMilliseconds}");
        if (options.DeadLetterTopic is not null) words += " " + options.DeadLetterTopic;
        if (options.MessageTtl is { } ttl) words += string.Create(CultureInfo.InvariantCulture, $" ttl={(long)ttl.TotalMilliseconds}");
        if (options.MaxLength is { } max) words += string.Create(CultureInfo.InvariantCulture, $" max={max}");
        if (options.RejectWhenFull) words += " overflow=reject";
        return Propose<bool>("RS", words);
    }

    private object ProposeEnqueue(string queue, int priority, string topic, string payload, string? key) =>
        Propose<object>("AQ", string.Create(CultureInfo.InvariantCulture, $"put {queue} {priority} {B64(topic)} {Optional(key)} {payload}"));

    private object ProposeDequeue(string queue, int max, long? leaseMs)
    {
        if (leaseMs > TimeSpan.FromDays(30).TotalMilliseconds) return Propose<object>("AQ", string.Create(CultureInfo.InvariantCulture, $"lease {queue} {max}"));
        var lease = leaseMs is > 0 ? " " + leaseMs.Value.ToString(CultureInfo.InvariantCulture) : "";
        return Propose<object>("RS", string.Create(CultureInfo.InvariantCulture, $"QDEQ {queue} {Math.Min(max, 1000)} 0{lease}"));
    }

    private object ProposeDrop(string queue, long throughOffset)
    {
        List<ulong> offsets;
        lock (_gate)
        {
            var dead = Core(queue).Dead;
            var last = dead.Count - 1;
            while (last >= 0 && dead[last].Offset != (ulong)throughOffset) last--;
            offsets = dead.Take(last + 1).Select(m => m.Offset).ToList();
        }

        return offsets.Count == 0 ? true : Propose<object>("AQ", $"drop {queue} {string.Join(',', offsets)}");
    }

    private object ProposeExchangePublish(string exchange, string routingKey, string payload, string? key, int priority) =>
        Propose<object>("AQ", string.Create(CultureInfo.InvariantCulture, $"route {exchange} {B64(routingKey)} {priority} {Optional(key)} {payload}"));

    private StreamEngine ProposeStream(string name, List<RoutingRule> rules)
    {
        if (GetStream(name) is { } existing) return existing;
        if (!IsLineWord(name)) throw new ArgumentException("In a cluster that mixes .NET and Rust nodes a stream name has no spaces.", nameof(name));

        var words = string.Concat(rules.Select(r => $" {r.Type.ToString().ToLowerInvariant()} {B64(r.Pattern)}"));
        return Propose<StreamEngine>("AQ", $"stream {name}{words}");
    }

    // ---- applying ----

    private PortableQueue Core(string name) =>
        _portable.TryGetValue(name, out var queue) ? queue : throw new KeyNotFoundException($"Queue '{name}' does not exist.");

    private static ulong Offset(string text) => ulong.Parse(text, CultureInfo.InvariantCulture);

    /// <summary>Base64 as the Rust server reads it: '=' anywhere is skipped.</summary>
    private static byte[] Bytes(string text)
    {
        var bytes = new List<byte>(text.Length * 3 / 4);
        uint buffer = 0;
        var bits = 0;
        foreach (var c in text)
        {
            if (c == '=') continue;
            var v = c switch
            {
                >= 'A' and <= 'Z' => c - 'A',
                >= 'a' and <= 'z' => c - 'a' + 26,
                >= '0' and <= '9' => c - '0' + 52,
                '+' => 62,
                '/' => 63,
                _ => throw new ArgumentException("Bad base64."),
            };
            buffer = (buffer << 6) | (uint)v;
            bits += 6;
            if (bits < 8) continue;
            bits -= 8;
            bytes.Add((byte)(buffer >> bits));
            buffer &= (1u << bits) - 1;
        }

        return [.. bytes];
    }

    private static string Utf8(string base64) => Encoding.UTF8.GetString(Bytes(base64));

    /// <summary>Runs one committed <c>RS</c> or <c>AQ</c> command. A command that is refused changes nothing.</summary>
    private object ApplyPortable(string[] f)
    {
        Replicating.Time = long.Parse(f[1], CultureInfo.InvariantCulture);
        var command = string.Join(' ', f, 2, f.Length - 2);
        object result;
        lock (_gate)
        {
            result = f[0] == "RS" ? ApplyLine(command) : ApplyShared(command.Split(' '));
        }

        FeedPending();
        return result;
    }

    private object ApplyLine(string line)
    {
        var all = line.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
        var parts = line.Split(' ', 4);
        string Part(int i) => i < parts.Length ? parts[i] : "";
        string[] Fields(int i) => Part(i).Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
        ArgumentException Refused() => new("The command was refused.");
        var command = Part(0).ToUpperInvariant();
        switch (command)
        {
            case "XDECLARE" or "XBIND" or "XUNBIND":
                if (command == "XDECLARE" && all.Length == 3) return Declare(all[1], all[2].ToLowerInvariant());
                if (command == "XBIND" && all.Length == 4) return BindHere(all[1], all[2], all[3]);
                if (command == "XUNBIND" && all.Length == 4) return Exchanges.Unbind(all[1], all[2], all[3], _log.NextOffset);
                throw Refused();
            case "XPUB":
            {
                var priority = 0;
                if (all.Length is not (4 or 5) || (all.Length == 5 && (!int.TryParse(all[4], out priority) || priority is < 0 or > 9))) throw Refused();
                if (!TopicMatcher.IsValidTopicName(all[2]) || Exchanges.TypeOf(all[1]) is null) throw new KeyNotFoundException($"Exchange '{all[1]}' does not exist.");
                var payload = Bytes(all[3]);
                var delivered = 0;
                foreach (var name in Exchanges.Route(all[1], all[2]).Order(StringComparer.Ordinal))
                {
                    if (EnqueueHere(name, all[2], payload, priority) is not null) delivered++;
                }

                return delivered;
            }

            case "QCREATE" or "QSET":
            {
                var tail = Fields(3);
                string? deadLetter = null;
                long? ttl = null;
                int? length = null;
                var reject = false;
                foreach (var field in tail.Skip(1))
                {
                    if (field.StartsWith("ttl=", StringComparison.Ordinal)) ttl = long.TryParse(field.AsSpan(4), NumberStyles.None, CultureInfo.InvariantCulture, out var t) && t > 0 ? t : throw Refused();
                    else if (field.StartsWith("max=", StringComparison.Ordinal)) length = int.TryParse(field.AsSpan(4), NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n > 0 ? n : throw Refused();
                    else if (field is "overflow=reject" or "overflow=drop") reject = field == "overflow=reject";
                    else deadLetter = deadLetter is null && TopicMatcher.IsValidTopicName(field) ? field : throw Refused();
                }

                if (!IsLineQueueName(Part(1)) || !int.TryParse(Part(2).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var deliveries) || deliveries < 1
                    || tail.Length == 0 || !long.TryParse(tail[0], NumberStyles.None, CultureInfo.InvariantCulture, out var lease) || lease < 1)
                {
                    throw Refused();
                }

                if (reject && length is null) throw Refused();
                var limit = (reject ? "!" : "") + (length?.ToString(CultureInfo.InvariantCulture) ?? "-");
                if (command == "QCREATE") return CreateHere(Part(1), deliveries, lease, ttl, limit, deadLetter, null);
                return Change(Part(1), q =>
                {
                    (q.MaxDeliveries, q.LeaseMs, q.TtlMs, q.DeadLetterTopic) = (deliveries, lease, ttl, deadLetter);
                    q.SetLength(limit);
                    q.Shorten();
                    return true;
                });
            }

            case "QPUB":
            {
                var fields = Fields(3);
                var priority = 0;
                if (fields.Length == 0 || !TopicMatcher.IsValidTopicName(Part(2)) || (fields.Length > 1 && (!int.TryParse(fields[1], out priority) || priority is < 0 or > 9))) throw Refused();
                RefuseIfFull(Part(1));
                return EnqueueHere(Part(1), Part(2), Bytes(fields[0]), priority) is { } offset ? (long)offset : throw new KeyNotFoundException($"Queue '{Part(1)}' does not exist.");
            }

            case "QDEQ":
            {
                var queue = Core(Part(1));
                var max = int.TryParse(Part(2).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var m) ? Math.Min(m, 1000) : 1;
                var fields = Fields(3);
                var lease = fields.Length > 1 && long.TryParse(fields[1], NumberStyles.None, CultureInfo.InvariantCulture, out var l) && l > 0 ? l : queue.LeaseMs;
                return LeaseHere(Part(1), queue, max, lease);
            }

            case "QACK":
                return Core(Part(1)).Ack(Part(2));
            case "QNACK":
            {
                var delay = long.TryParse(Part(3).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var d) ? d : 0;
                return Change(Part(1), q => q.Nack(Replicating.Now, Part(2), delay));
            }

            case "QREPLAY":
            {
                var max = int.TryParse(Part(2).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var m) ? m : 1000;
                return Change(Part(1), q => q.Replay(max));
            }

            case "GCOMMIT":
            {
                if (!long.TryParse(Part(2).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var next) || next > _log.NextOffset) throw Refused();
                StreamHere(LineGroups).Store(Part(1), next);
                return next;
            }

            default:
                throw new InvalidDataException("Unknown command of the line protocol in the replicated log.");
        }
    }

    private object ApplyShared(string[] w)
    {
        switch (w)
        {
            case ["create", var name, var ttl, var length, var deliveries, var settings]:
                return CreateHere(name, int.Parse(deliveries, CultureInfo.InvariantCulture), 30_000,
                    long.TryParse(ttl, out var t) ? t : null, length, null, Utf8(settings));
            case ["queue", var name, var ttl, var length, var deliveries, var lease, var deadLetter, var settings, .. var bound]:
            {
                var existing = _queues.ContainsKey(name);
                var queue = CreateHere(name, int.Parse(deliveries, CultureInfo.InvariantCulture), long.Parse(lease, CultureInfo.InvariantCulture),
                    long.TryParse(ttl, out var ms) ? ms : null, length,
                    deadLetter == "-" ? null : Utf8(deadLetter), settings == "-" ? null : Utf8(settings));
                foreach (var binding in existing && PortableRules(name).Count > 0 ? [] : bound)
                {
                    var part = binding.Split(':');
                    Declare(part[0], part[1]);
                    BindHere(part[0], name, Utf8(part[2]));
                }

                return queue;
            }

            case ["put", var name, var priority, var topic, var key, var payload]:
                RefuseIfFull(name);
                return EnqueueHere(name, Utf8(topic), Bytes(payload), int.Parse(priority, CultureInfo.InvariantCulture), key == "-" ? null : Utf8(key)) is { } put
                    ? (long)put : throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            case ["route", var exchange, var routingKey, var priority, var key, var payload]:
            {
                if (Exchanges.TypeOf(exchange) is null) throw new KeyNotFoundException($"Exchange '{exchange}' does not exist.");
                var (to, bytes, kept) = (Utf8(routingKey), Bytes(payload), key == "-" ? null : Utf8(key));
                var delivered = 0;
                foreach (var name in Exchanges.Route(exchange, to).Order(StringComparer.Ordinal))
                {
                    if (EnqueueHere(name, to, bytes, int.Parse(priority, CultureInfo.InvariantCulture), kept) is not null) delivered++;
                }

                return delivered;
            }

            case ["delete", var name]:
            {
                var existed = _portable.Remove(name);
                if (_queues.Remove(name, out var queue)) queue.Dispose();
                Exchanges.RemoveDestination(name);
                return existed;
            }

            case ["enqueue", var name, var priority, var payload]:
                return EnqueueHere(name, name, Bytes(payload), int.Parse(priority, CultureInfo.InvariantCulture)) is { } offset
                    ? (long)offset : throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            case ["lease", var name, var max]:
                return LeaseHere(name, Core(name), int.Parse(max, CultureInfo.InvariantCulture), HeldLeaseMs);
            case ["ack", var name, var token]:
                return Core(name).Ack(token);
            case ["requeue", var name, var token]:
                return Change(name, q => q.Nack(Replicating.Now, token, 0));
            case ["reject", var name, var token]:
                return Change(name, q => q.Reject(token));
            case ["release", var name]:
                return Change(name, q => q.ReleaseHeld(Replicating.Now));
            case ["purge", var name]:
                return Change(name, q => q.Purge());
            case ["drop", var name, var offsets]:
                return Change(name, q => { q.DropDead(offsets.Split(',').Select(Offset).ToHashSet()); return true; });
            case ["xdeclare", var name, var kind]:
                return Declare(name, kind);
            case ["xdelete", var name]:
                return Exchanges.Remove(name);
            case ["xbind", var exchange, var destination, var pattern]:
                return BindHere(exchange, destination, Utf8(pattern));
            case ["xunbind", var exchange, var destination, var pattern]:
                return Exchanges.Unbind(exchange, destination, Utf8(pattern), _log.NextOffset);
            case ["retain", var at, var topic, var key, var payload, .. var more] when more.Length <= 1:
            {
                Retained(new MessageEnvelope(Utf8(topic), Bytes(payload), long.Parse(at, CultureInfo.InvariantCulture), key == "-" ? null : Utf8(key))
                {
                    Properties = more.Length == 1 ? Bytes(more[0]) : default(ReadOnlyMemory<byte>),
                });
                return true;
            }

            case ["lock" or "unlock", ..]:
                return ApplyLock(w);
            case ["commit", var stream, var group, var next]:
                StreamHere(stream).Store(group, long.Parse(next, CultureInfo.InvariantCulture));
                return true;
            case ["acl", var sign, var user, var action, var filter, var allow]:
                return ChangeAcl(new AclChange(sign == "+", Utf8(user), Enum.Parse<AclAction>(action), Utf8(filter), allow == "1"));
            case ["stream", var name, .. var rules]:
                return PutStream(name, rules);
            default:
                throw new InvalidDataException("Unknown operation in the replicated log.");
        }
    }

    private bool Declare(string name, string kind)
    {
        if (!ExchangeKinds.Contains(kind)) throw new ArgumentException("Bad exchange type.", nameof(kind));
        Exchanges.Declare(name, Enum.Parse<ExchangeType>(kind, ignoreCase: true));
        return true;
    }

    private bool BindHere(string exchange, string destination, string pattern)
    {
        if (destination.StartsWith(ExchangeRegistry.ExchangePrefix, StringComparison.Ordinal))
        {
            if (Exchanges.TypeOf(destination[ExchangeRegistry.ExchangePrefix.Length..]) is null) throw new KeyNotFoundException($"'{destination}' does not exist.");
        }
        else if (!_portable.ContainsKey(destination))
        {
            throw new KeyNotFoundException($"Queue '{destination}' does not exist.");
        }

        Exchanges.Bind(exchange, destination, pattern, _log.NextOffset);
        return true;
    }

    private QueueLeaseEngine CreateHere(string name, int deliveries, long leaseMs, long? ttl, string length, string? deadLetterTopic, string? clientData)
    {
        if (_queues.TryGetValue(name, out var existing)) return existing;
        RefuseCaseCollision(_queues.Keys, name);
        var core = new PortableQueue(deliveries, leaseMs) { TtlMs = ttl, DeadLetterTopic = deadLetterTopic, ClientData = clientData };
        core.SetLength(length);
        _portable[name] = core;
        return _queues[name] = new QueueLeaseEngine(name, core, this);
    }

    private void RefuseIfFull(string name)
    {
        if (_portable.TryGetValue(name, out var queue) && queue.IsFull) throw new QueueFullException(name);
    }

    private ulong? EnqueueHere(string name, string topic, byte[] payload, int priority, string? key = null)
    {
        if (!_portable.TryGetValue(name, out var queue)) return null;
        var offset = queue.Enqueue(Replicating.Now, topic, payload, priority, key);
        PublishDead(queue); // a full queue dead-letters its oldest
        return offset;
    }

    private T Change<T>(string name, Func<PortableQueue, T> change)
    {
        var queue = Core(name);
        var result = change(queue);
        PublishDead(queue);
        return result;
    }

    private IReadOnlyList<Lease> LeaseHere(string name, PortableQueue queue, int max, long leaseMs)
    {
        var held = queue.Dequeue(Replicating.Now, max, leaseMs);
        PublishDead(queue);
        return held.Select(h => new Lease(h.Token, (long)h.Message.Offset,
            new MessageEnvelope(h.Message.Topic, h.Message.Payload, h.Message.BornMs, h.Message.Key), h.ExpiresAtMs, h.Attempt)).ToList();
    }

    /// <summary>A copy of each new dead letter goes to the dead-letter topic of its queue.</summary>
    private void PublishDead(PortableQueue queue)
    {
        foreach (var message in queue.TakeDied())
        {
            if (queue.DeadLetterTopic is not { } topic) continue;
            var copy = new MessageEnvelope(topic, message.Payload, Replicating.Now, message.Key);
            _log.AppendBuffered(copy);
            RaisePublished(copy);
            _toFeed.Add(copy);
        }
    }

    /// <summary>Copies a published message into the queues whose rules take its topic, once each.</summary>
    private void FeedPortable(MessageEnvelope envelope)
    {
        lock (_gate)
        {
            var queues = RuleExchanges.Where(x => Exchanges.TypeOf(x) is not null)
                .SelectMany(x => Exchanges.Route(x, envelope.Topic))
                .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
            foreach (var queue in queues) EnqueueHere(queue, envelope.Topic, envelope.Payload.ToArray(), 0, envelope.Key);
        }
    }

    private void FeedPending()
    {
        var waiting = _toFeed;
        _toFeed = [];
        var time = Replicating.Time;
        foreach (var envelope in waiting)
        {
            Replicating.Time = envelope.TimestampMs;
            FeedPortable(envelope);
        }

        Replicating.Time = time;
    }

    private StreamEngine StreamHere(string name)
    {
        ValidateName(name);
        return _streams.TryGetValue(name, out var stream)
            ? stream
            : _streams[name] = new StreamEngine(name, _log, Path.Combine(_dataDirectory, "streams", name), []) { Owner = this };
    }

    private StreamEngine PutStream(string name, string[] words)
    {
        ValidateName(name);
        var rules = words.Chunk(2).Select(pair => new RoutingRule(Enum.Parse<ExchangeType>(pair[0], ignoreCase: true), Utf8(pair[1]))).ToList();
        var stream = new StreamEngine(name, _log, Path.Combine(_dataDirectory, "streams", name), rules) { Owner = this };
        _streams[name] = stream;
        return stream;
    }

    /// <summary>The rules of a queue, from the bindings that stand for them.</summary>
    internal IReadOnlyList<RoutingRule> PortableRules(string queue) =>
        RuleExchanges.Where(x => Exchanges.TypeOf(x) is not null)
            .SelectMany(x => Exchanges.Bindings(x).Where(b => b.Queue == queue).Select(b => new RoutingRule(Exchanges.TypeOf(x)!.Value, b.Pattern)))
            .ToList();

    // ---- snapshots, in the lines of the Rust server ----

    private void ExportPortable(List<string> lines)
    {
        foreach (var (name, queue) in _portable.OrderBy(q => q.Key, StringComparer.Ordinal)) queue.Export(name, lines);
        Exchanges.ExportPortable(lines);
        foreach (var (name, stream) in _streams.OrderBy(s => s.Key, StringComparer.Ordinal))
        {
            if (name == LineGroups) continue;
            lines.Add($"ST {name}" + string.Concat(stream.Rules.Select(r => $" {r.Type.ToString().ToLowerInvariant()} {B64(r.Pattern)}")));
        }

        ExportRetained(lines);

        // The Rust server keeps the offsets of streams with those of the line protocol, as s~stream~group.
        foreach (var (name, stream) in _streams.OrderBy(s => s.Key, StringComparer.Ordinal))
        {
            foreach (var group in stream.ListGroups().Order(StringComparer.Ordinal))
            {
                var key = name == LineGroups ? group : $"s~{name}~{group}";
                lines.Add(string.Create(CultureInfo.InvariantCulture, $"RG {key} {stream.GetCommitted(group)}"));
            }
        }
    }

    private void Retained(MessageEnvelope message)
    {
        _retained.Set(message);
        _retained.Save(message.Topic);
    }

    /// <summary>The retained messages, as lines both implementations read.</summary>
    private void ExportRetained(List<string> lines)
    {
        foreach (var message in _retained.Messages.OrderBy(m => m.Topic, StringComparer.Ordinal))
        {
            lines.Add(string.Create(CultureInfo.InvariantCulture,
                $"RM {message.TimestampMs} {B64(message.Topic)} {(message.Key is null ? "-" : B64(message.Key))} {Convert.ToBase64String(message.Payload.Span)}{(message.Properties.IsEmpty ? "" : " " + Convert.ToBase64String(message.Properties.Span))}"));
        }
    }

    private void ClearRetained()
    {
        foreach (var message in _retained.Messages.ToList()) Retained(message with { Payload = ReadOnlyMemory<byte>.Empty });
    }

    private void ClearPortable()
    {
        _portable.Clear();
        _toFeed = [];
    }

    private void LoadPortableLine(string[] f)
    {
        switch (f[0])
        {
            case "RQ":
                var core = PortableQueue.Create(f);
                _portable[f[1]] = core;
                _queues[f[1]] = new QueueLeaseEngine(f[1], core, this);
                break;
            case "RC" or "RR" or "RY" or "RL" or "RZ" or "RA" or "RN":
                Core(f[1]).Import(f);
                break;
            case "RX":
                Exchanges.Declare(f[1], Enum.Parse<ExchangeType>(f[2], ignoreCase: true));
                break;
            case "RB":
                Exchanges.Bind(f[1], f[2], string.Join(' ', f[3..]), 0);
                break;
            case "ST":
                PutStream(f[1], f[2..]);
                break;
            case "KL" or "KH":
                ImportLock(f);
                break;
            case "RM":
                ApplyShared(["retain", .. f[1..]]);
                break;
            case "RG":
                var (stream, group) = f[1].Split('~') is ["s", var s, var g] ? (s, g) : (LineGroups, f[1]);
                StreamHere(stream).Store(group, long.Parse(f[2], CultureInfo.InvariantCulture));
                break;
            default:
                throw BadSnapshot("The snapshot holds state of another implementation: every .NET node of a mixed cluster needs Portable.");
        }
    }
}
