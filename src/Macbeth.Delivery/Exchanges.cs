using System.Text.Json;
using Macbeth.Core;

namespace Macbeth.Delivery;

/// <summary>A binding of a queue (or, as <c>x:name</c>, of another exchange) to an exchange. It applies to the log offsets from <see cref="From"/> up to <see cref="To"/> (excluded).</summary>
public sealed record ExchangeBinding(string Exchange, string Queue, string Pattern, long From, long? To);

/// <summary>
/// Named exchanges and their bindings, with RabbitMQ semantics: a binding affects only what is published while it exists.
/// A message published to an exchange is one record of the main log, under the reserved topic <c>$x/exchange/routingKey</c>;
/// a queue takes it when one of its bindings covered that offset and matches the routing key.
/// </summary>
public sealed class ExchangeRegistry
{
    public const string TopicPrefix = "$x/";
    /// <summary>A message put straight into one queue is logged under <c>$q/{queue}/{topic}</c>: nothing else takes it.</summary>
    public const string QueuePrefix = "$q/";

    /// <summary>The priority an exchange publish carries in its internal topic, <c>$x/{exchange};{priority}/{key}</c>.</summary>
    internal static int PriorityOf(string topic)
    {
        if (!topic.StartsWith(TopicPrefix, StringComparison.Ordinal)) return 0;
        var slash = topic.IndexOf('/', TopicPrefix.Length);
        return slash > 2 && topic[slash - 2] == ';' && char.IsAsciiDigit(topic[slash - 1]) ? topic[slash - 1] - '0' : 0;
    }

    /// <summary>Topics that only the broker writes.</summary>
    public static bool IsReserved(string topic) =>
        topic.StartsWith(TopicPrefix, StringComparison.Ordinal) || topic.StartsWith(QueuePrefix, StringComparison.Ordinal);
    /// <summary>A destination that starts with this is an exchange: what matches is routed again there.</summary>
    public const string ExchangePrefix = "x:";
    private const int MaxBindings = 10_000;

    private readonly object _gate = new();
    private readonly string _path;
    private readonly Dictionary<string, ExchangeType> _exchanges = new(StringComparer.Ordinal);
    private readonly List<ExchangeBinding> _bindings = [];

    private sealed record Stored(Dictionary<string, ExchangeType> Exchanges, List<ExchangeBinding> Bindings);

    internal ExchangeRegistry(string path)
    {
        _path = path;
        if (File.Exists(path) && JsonSerializer.Deserialize<Stored>(File.ReadAllText(path)) is { } stored)
        {
            foreach (var pair in stored.Exchanges) _exchanges[pair.Key] = pair.Value;
            _bindings.AddRange(stored.Bindings);
        }
    }

    internal void Declare(string name, ExchangeType type)
    {
        if (!IsValidName(name))
        {
            throw new ArgumentException("Exchange names are 1-127 letters, digits, '-', '_' or '.'.", nameof(name));
        }

        if (!Enum.IsDefined(type))
        {
            throw new ArgumentOutOfRangeException(nameof(type));
        }

        lock (_gate)
        {
            if (_exchanges.TryGetValue(name, out var existing))
            {
                if (existing != type) throw new ArgumentException("The exchange exists with another type.", nameof(type));
                return;
            }

            _exchanges[name] = type;
            Save();
        }
    }

    private static bool IsValidName(string? name) =>
        name is { Length: >= 1 and <= 127 } && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.');

    public ExchangeType? TypeOf(string name)
    {
        lock (_gate) return _exchanges.TryGetValue(name, out var type) ? type : null;
    }

    /// <summary>The exchanges, by name.</summary>
    public IReadOnlyList<(string Name, ExchangeType Type)> List()
    {
        lock (_gate) return _exchanges.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => (e.Key, e.Value)).ToList();
    }

    /// <summary>The bindings that exist now.</summary>
    public IReadOnlyList<ExchangeBinding> Bindings(string exchange)
    {
        lock (_gate) return _bindings.Where(b => b.Exchange == exchange && b.To is null).ToList();
    }

    internal void Bind(string exchange, string queue, string pattern, long offset)
    {
        ArgumentNullException.ThrowIfNull(pattern);
        lock (_gate)
        {
            var type = Require(exchange);
            var valid = type switch
            {
                ExchangeType.Fanout => true,
                ExchangeType.Topic => TopicMatcher.IsValidFilter(pattern),
                ExchangeType.Headers => RoutingRule.IsHeadersPattern(pattern),
                ExchangeType.Words => !pattern.Any(c => char.IsWhiteSpace(c) || char.IsControl(c)),
                _ => pattern.Length == 0 || TopicMatcher.IsValidTopicName(pattern),
            };
            if (!valid) throw new ArgumentException("The binding pattern is not valid for this exchange.", nameof(pattern));
            if (_bindings.Any(b => b.To is null && b.Exchange == exchange && b.Queue == queue && b.Pattern == pattern)) return;
            if (_bindings.Count >= MaxBindings) throw new ArgumentException("Too many bindings.");
            _bindings.Add(new ExchangeBinding(exchange, queue, pattern, offset, null));
            Save();
        }
    }

    /// <summary>Forgets the bindings to a queue (or <c>x:exchange</c>), including the closed ones.</summary>
    internal void RemoveDestination(string destination)
    {
        lock (_gate)
        {
            if (_bindings.RemoveAll(b => b.Queue == destination) > 0) Save();
        }
    }

    internal bool Remove(string name)
    {
        lock (_gate)
        {
            if (!_exchanges.Remove(name)) return false;
            _bindings.RemoveAll(b => b.Exchange == name || b.Queue == ExchangePrefix + name);
            Save();
            return true;
        }
    }

    internal bool Unbind(string exchange, string queue, string pattern, long offset)
    {
        lock (_gate)
        {
            var index = _bindings.FindIndex(b => b.To is null && b.Exchange == exchange && b.Queue == queue && b.Pattern == pattern);
            if (index < 0) return false;
            // Kept, closed: messages published before this point are still delivered.
            _bindings[index] = _bindings[index] with { To = offset };
            Save();
            return true;
        }
    }

    /// <summary>Queues that take a message with this routing key published now.</summary>
    internal IReadOnlyList<string> Route(string exchange, string routingKey)
    {
        lock (_gate)
        {
            Require(exchange);
            return Queues(exchange, routingKey, b => b.To is null);
        }
    }

    /// <summary>The queues reached from the exchange through the bindings that hold, following exchange bindings once.</summary>
    private List<string> Queues(string exchange, string routingKey, Func<ExchangeBinding, bool> holds)
    {
        var queues = new HashSet<string>(StringComparer.Ordinal);
        var seen = new HashSet<string>(StringComparer.Ordinal) { exchange };
        var next = new Stack<string>([exchange]);
        while (next.TryPop(out var current))
        {
            if (!_exchanges.TryGetValue(current, out var type)) continue;
            foreach (var b in _bindings)
            {
                if (b.Exchange != current || !holds(b) || !Matches(type, b.Pattern, routingKey)) continue;
                if (!b.Queue.StartsWith(ExchangePrefix, StringComparison.Ordinal)) queues.Add(b.Queue);
                else if (seen.Add(b.Queue[ExchangePrefix.Length..])) next.Push(b.Queue[ExchangePrefix.Length..]);
            }
        }

        return [.. queues];
    }

    /// <summary>True when the queue takes the record with this <c>$x/</c> topic at this offset.</summary>
    internal bool Accepts(string queue, string topic, long offset)
    {
        var slash = topic.IndexOf('/', TopicPrefix.Length);
        if (slash < 0) return false;
        var exchange = topic[TopicPrefix.Length..slash];
        if (exchange.IndexOf(';') is >= 0 and var mark) exchange = exchange[..mark]; // the priority of the message
        var routingKey = topic[(slash + 1)..];
        lock (_gate)
        {
            return Queues(exchange, routingKey, b => offset >= b.From && (b.To is null || offset < b.To)).Contains(queue);
        }
    }

    // ---- snapshots of a replica; the file is saved once, after all lines ----

    internal void Export(List<string> lines)
    {
        lock (_gate)
        {
            lines.AddRange(_exchanges.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"NX {e.Key} {(int)e.Value}"));
            lines.AddRange(_bindings.Select(b => FormattableString.Invariant(
                $"NB {b.Exchange} {b.Queue} {Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(b.Pattern))} {b.From} {b.To?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"}")));
        }
    }

    /// <summary>The lines of the Rust server: the bindings that hold now.</summary>
    internal void ExportPortable(List<string> lines)
    {
        lock (_gate)
        {
            lines.AddRange(_exchanges.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"RX {e.Key} {e.Value.ToString().ToLowerInvariant()}"));
            lines.AddRange(_bindings.Where(b => b.To is null).Select(b => $"RB {b.Exchange} {b.Queue} {b.Pattern}"));
        }
    }

    internal void Import(string[] f)
    {
        var invariant = System.Globalization.CultureInfo.InvariantCulture;
        lock (_gate)
        {
            if (f[0] == "NX") _exchanges[f[1]] = (ExchangeType)int.Parse(f[2], invariant);
            else
            {
                _bindings.Add(new ExchangeBinding(f[1], f[2], System.Text.Encoding.UTF8.GetString(Convert.FromBase64String(f[3])),
                    long.Parse(f[4], invariant), f[5] == "-" ? null : long.Parse(f[5], invariant)));
            }
        }
    }

    internal void Clear()
    {
        lock (_gate)
        {
            _exchanges.Clear();
            _bindings.Clear();
        }
    }

    private static bool Matches(ExchangeType type, string pattern, string routingKey) => new RoutingRule(type, pattern).Matches(routingKey);

    private ExchangeType Require(string exchange) =>
        _exchanges.TryGetValue(exchange, out var type) ? type : throw new KeyNotFoundException($"Exchange '{exchange}' does not exist.");

    internal void Save()
    {
        var temporary = _path + ".tmp";
        using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write))
        {
            JsonSerializer.Serialize(file, new Stored(_exchanges, _bindings));
            file.Flush(flushToDisk: true);
        }

        File.Move(temporary, _path, overwrite: true);
    }
}
