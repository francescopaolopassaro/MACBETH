using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Macbeth.Core;

namespace Macbeth.Protocol.Mqtt;

/// <summary>
/// What the broker owes one client: subscriptions, QoS 1/2 messages not yet acknowledged and QoS 2 ids received.
/// With a clean session it lives as long as the connection. Otherwise it is kept, also across restarts, in an
/// append-only journal, and unacknowledged messages are sent again when the client comes back (MQTT 3.1.1, 4.4).
/// </summary>
internal sealed class MqttSessionState : IDisposable
{
    /// <summary>Messages sent and waiting for an acknowledgement at the same time.</summary>
    private const int Window = 100;

    private sealed class Message
    {
        public required long Sequence;
        public required string Topic;
        public required byte[] Payload;
        public required byte Qos;
        public required bool Retain;
        public byte[] Properties = [];  // MQTT 5, as they travel
        public long PublishedMs;        // for the message expiry
        public ushort PacketId; // 0 until sent for the first time
        public bool Released;   // PUBREC received: only PUBREL is left to do
        public bool Sent;       // sent on the current connection
    }

    private readonly object _gate = new();
    private readonly Dictionary<string, Subscription> _subscriptions = new(StringComparer.Ordinal);
    // Of the connection attached now.
    private byte _level = MqttCodec.ProtocolLevel311;
    private int _window = Window;
    private int _maxPacket = int.MaxValue;
    // Topic aliases towards the client of this connection: the first topics sent take them.
    private readonly Dictionary<string, ushort> _aliases = new(StringComparer.Ordinal);
    private int _aliasMaximum;
    private readonly LinkedList<Message> _pending = new();
    private readonly HashSet<ushort> _inbound = [];
    private readonly int _maxPending;
    private readonly string? _path;
    private FileStream? _journal;
    private int _journalLines;
    private long _sequence;
    private ushort _packetId;
    private Func<byte[], bool>? _send;
    private object? _owner;

    /// <summary>Prefix of a shared subscription: <c>$share/group/filter</c>.</summary>
    internal const string SharePrefix = "$share/";

    /// <summary>The filter inside a shared subscription; null when the group or the filter is missing.</summary>
    internal static string? SharedFilter(string subscription)
    {
        var slash = subscription.IndexOf('/', SharePrefix.Length);
        if (slash <= SharePrefix.Length || slash == subscription.Length - 1) return null;
        var group = subscription.AsSpan(SharePrefix.Length, slash - SharePrefix.Length);
        return group.IndexOfAny('+', '#') >= 0 ? null : subscription[(slash + 1)..];
    }

    /// <summary>Granted QoS and, for MQTT 5, the options byte and the identifier (0: none).</summary>
    private readonly record struct Subscription(byte Qos, byte Options, uint Identifier = 0)
    {
        public bool NoLocal => (Options & 0x04) != 0;

        public bool AsPublished => (Options & 0x08) != 0;
    }

    private MqttSessionState(string? path, string clientId, string? user, int maxPending)
    {
        _path = path;
        ClientId = clientId;
        User = user;
        _maxPending = maxPending;
    }

    public string ClientId { get; }

    /// <summary>The user that owns the session: another user with the same client id does not inherit it.</summary>
    public string? User { get; }

    public bool Persistent => _path is not null;

    /// <summary>When the client of a kept session went away (Unix milliseconds); null while it is connected.</summary>
    public long? OfflineSinceMs { get; private set; }

    /// <summary>MQTT 5 Session Expiry Interval in seconds; null for a session of a 3.1.1 client.</summary>
    public uint? ExpirySeconds { get; private set; }

    public void SetExpiry(uint? seconds)
    {
        lock (_gate)
        {
            if (ExpirySeconds == seconds) return;
            ExpirySeconds = seconds;
            Note($"E {(seconds is { } s ? s.ToString(CultureInfo.InvariantCulture) : "-")}\n", durable: true);
        }
    }

    /// <summary>True when some subscription asks not to receive what this client publishes.</summary>
    public bool HasNoLocal
    {
        get { lock (_gate) return _subscriptions.Values.Any(s => s.NoLocal); }
    }

    private static long Now() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    public static MqttSessionState Temporary(string clientId, string? user, int maxPending) => new(null, clientId, user, maxPending);

    public static MqttSessionState Create(string directory, string clientId, string? user, int maxPending)
    {
        Directory.CreateDirectory(directory);
        var state = new MqttSessionState(PathOf(directory, clientId), clientId, user, maxPending);
        state.Rewrite();
        return state;
    }

    private static string PathOf(string directory, string clientId) =>
        Path.Combine(directory, Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(clientId))) + ".session");

    public static IEnumerable<MqttSessionState> LoadAll(string directory, int maxPending)
    {
        if (!Directory.Exists(directory))
        {
            yield break;
        }

        foreach (var path in Directory.EnumerateFiles(directory, "*.session"))
        {
            if (Load(path, maxPending) is { } state)
            {
                yield return state;
            }
        }
    }

    private static MqttSessionState? Load(string path, int maxPending)
    {
        var lines = File.ReadAllText(path).Split('\n');
        var head = lines[0].Split(' ');
        if (lines.Length < 2 || head is not ["C", var id, var user])
        {
            return null;
        }

        var state = new MqttSessionState(path, Decode(id), user == "-" ? null : Decode(user[1..]), maxPending);
        var bySequence = new Dictionary<long, LinkedListNode<Message>>();
        // The piece after the last newline is a line cut by a crash.
        foreach (var line in lines.Skip(1).SkipLast(1))
        {
            var f = line.Split(' ');
            switch (f[0])
            {
                case "S" when f.Length is 3 or 4 or 5:
                    state._subscriptions[Decode(f[1])] = new Subscription(byte.Parse(f[2], CultureInfo.InvariantCulture),
                        f.Length >= 4 ? byte.Parse(f[3], CultureInfo.InvariantCulture) : (byte)0,
                        f.Length == 5 ? uint.Parse(f[4], CultureInfo.InvariantCulture) : 0);
                    break;
                case "E" when f.Length == 2:
                    state.ExpirySeconds = f[1] == "-" ? null : uint.Parse(f[1], CultureInfo.InvariantCulture);
                    break;
                case "X" when f.Length == 2:
                    state._subscriptions.Remove(Decode(f[1]));
                    break;
                case "M" when f.Length is 6 or 8:
                    var message = new Message
                    {
                        Sequence = long.Parse(f[1], CultureInfo.InvariantCulture), Qos = byte.Parse(f[2], CultureInfo.InvariantCulture),
                        Retain = f[3] == "1", Topic = Decode(f[4]), Payload = Convert.FromBase64String(f[5]),
                        Properties = f.Length == 8 ? Convert.FromBase64String(f[6]) : [],
                        PublishedMs = f.Length == 8 ? long.Parse(f[7], CultureInfo.InvariantCulture) : 0,
                    };
                    bySequence[message.Sequence] = state._pending.AddLast(message);
                    state._sequence = Math.Max(state._sequence, message.Sequence);
                    break;
                case "P" when f.Length == 3 && bySequence.TryGetValue(long.Parse(f[1], CultureInfo.InvariantCulture), out var sent):
                    sent.Value.PacketId = ushort.Parse(f[2], CultureInfo.InvariantCulture);
                    break;
                case "R" when f.Length == 2 && bySequence.TryGetValue(long.Parse(f[1], CultureInfo.InvariantCulture), out var released):
                    released.Value.Released = true;
                    break;
                case "D" when f.Length == 2 && bySequence.Remove(long.Parse(f[1], CultureInfo.InvariantCulture), out var done):
                    state._pending.Remove(done);
                    break;
                case "I" when f.Length == 2:
                    state._inbound.Add(ushort.Parse(f[1], CultureInfo.InvariantCulture));
                    break;
                case "J" when f.Length == 2:
                    state._inbound.Remove(ushort.Parse(f[1], CultureInfo.InvariantCulture));
                    break;
                case "O" when f.Length == 2:
                    var since = long.Parse(f[1], CultureInfo.InvariantCulture);
                    state.OfflineSinceMs = since > 0 ? since : null;
                    break;
            }
        }

        // Connected when the server stopped: away from now.
        state.OfflineSinceMs ??= Now();

        state.Rewrite();
        return state;
    }

    private static string Encode(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string Decode(string text) => Encoding.UTF8.GetString(Convert.FromBase64String(text));

    private static string MessageLine(Message m) =>
        $"M {m.Sequence} {m.Qos} {(m.Retain ? 1 : 0)} {Encode(m.Topic)} {Convert.ToBase64String(m.Payload)}"
        + (m.Properties.Length == 0 ? "\n" : $" {Convert.ToBase64String(m.Properties)} {m.PublishedMs}\n");

    private static string SubscriptionLine(string filter, Subscription s) =>
        $"S {Encode(filter)} {s.Qos}" + (s.Identifier != 0 ? $" {s.Options} {s.Identifier}\n" : s.Options == 0 ? "\n" : $" {s.Options}\n");

    /// <summary>Writes the current state as a new journal, atomically.</summary>
    private void Rewrite()
    {
        if (_path is null)
        {
            return;
        }

        var text = new StringBuilder($"C {Encode(ClientId)} {(User is null ? "-" : "=" + Encode(User))}\n");
        foreach (var (filter, subscription) in _subscriptions)
        {
            text.Append(SubscriptionLine(filter, subscription));
        }

        if (ExpirySeconds is { } expiry)
        {
            text.Append($"E {expiry}\n");
        }

        foreach (var m in _pending)
        {
            text.Append(MessageLine(m));
            if (m.PacketId != 0) text.Append($"P {m.Sequence} {m.PacketId}\n");
            if (m.Released) text.Append($"R {m.Sequence}\n");
        }

        foreach (var id in _inbound)
        {
            text.Append($"I {id}\n");
        }

        if (OfflineSinceMs is { } away)
        {
            text.Append($"O {away}\n");
        }

        _journal?.Dispose();
        var temporary = _path + ".tmp";
        using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write))
        {
            file.Write(Encoding.UTF8.GetBytes(text.ToString()));
            file.Flush(flushToDisk: true);
        }

        File.Move(temporary, _path, overwrite: true);
        _journal = new FileStream(_path, FileMode.Append, FileAccess.Write, FileShare.Read);
        _journalLines = 0;
    }

    private void Note(string line, bool durable = false)
    {
        if (_journal is null)
        {
            return;
        }

        _journal.Write(Encoding.UTF8.GetBytes(line));
        _journal.Flush(durable);
        if (++_journalLines > 1000 + (4 * (_pending.Count + _subscriptions.Count + _inbound.Count)))
        {
            Rewrite();
        }
    }

    /// <summary>Connects the state to a connection: what was not acknowledged is sent again, then what waited.</summary>
    public void Attach(object owner, Func<byte[], bool> send, byte level = MqttCodec.ProtocolLevel311, int receiveMaximum = Window, int maxPacket = int.MaxValue, int aliasMaximum = 0)
    {
        lock (_gate)
        {
            _level = level;
            _window = Math.Min(Window, receiveMaximum);
            _maxPacket = maxPacket;
            _aliasMaximum = aliasMaximum;
            _aliases.Clear();
            _owner = owner;
            _send = send;
            if (OfflineSinceMs is not null)
            {
                OfflineSinceMs = null;
                Note("O 0\n", durable: true);
            }
            foreach (var m in _pending)
            {
                m.Sent = false;
            }

            Pump();
        }
    }

    public void Detach(object owner)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_owner, owner))
            {
                _owner = null;
                _send = null;
                OfflineSinceMs = Now();
                Note($"O {OfflineSinceMs}\n", durable: true);
            }
        }
    }

    /// <summary>False when a new subscription would pass the limit.</summary>
    public bool Subscribe(string filter, byte qos, int limit, byte options, out bool existed, uint identifier = 0)
    {
        lock (_gate)
        {
            existed = _subscriptions.ContainsKey(filter);
            if (_subscriptions.Count >= limit && !existed)
            {
                return false;
            }

            var subscription = new Subscription(qos, (byte)(options & 0x3C), identifier);
            _subscriptions[filter] = subscription;
            Note(SubscriptionLine(filter, subscription), durable: true);
            return true;
        }
    }

    public bool Unsubscribe(string filter)
    {
        lock (_gate)
        {
            if (!_subscriptions.Remove(filter)) return false;
            Note($"X {Encode(filter)}\n", durable: true);
            return true;
        }
    }

    /// <summary>A message published on the broker: kept and sent if a subscription of this client alone matches.</summary>
    public void Offer(MessageEnvelope message)
    {
        lock (_gate)
        {
            byte qos = 0;
            var matched = false;
            var asPublished = false;
            List<uint>? identifiers = null;
            var (retained, origin) = Marks(message);
            foreach (var (filter, subscription) in _subscriptions)
            {
                if (!filter.StartsWith(SharePrefix, StringComparison.Ordinal)
                    && TopicMatcher.Matches(filter, message.Topic) && !(subscription.NoLocal && origin == ClientId))
                {
                    matched = true;
                    qos = Math.Max(qos, subscription.Qos);
                    asPublished |= subscription.AsPublished;
                    if (subscription.Identifier != 0) (identifiers ??= []).Add(subscription.Identifier);
                }
            }

            if (matched)
            {
                Add(message, Math.Min(qos, message.DeliveryQos), retain: asPublished && retained, identifiers);
            }
        }
    }

    /// <summary>The shared subscriptions of this client that match a topic.</summary>
    public IEnumerable<string> SharedMatches(string topic)
    {
        lock (_gate)
        {
            return _subscriptions.Keys
                .Where(f => f.StartsWith(SharePrefix, StringComparison.Ordinal) && SharedFilter(f) is { } inner && TopicMatcher.Matches(inner, topic))
                .ToList();
        }
    }

    public bool Connected
    {
        get { lock (_gate) return _send is not null; }
    }

    /// <summary>A message this member was chosen for, among those of a shared subscription.</summary>
    public void OfferShared(MessageEnvelope message, string filter)
    {
        lock (_gate)
        {
            if (!_subscriptions.TryGetValue(filter, out var subscription)) return;
            Add(message, Math.Min(subscription.Qos, message.DeliveryQos), retain: subscription.AsPublished && Marks(message).Retained,
                subscription.Identifier != 0 ? [subscription.Identifier] : null);
        }
    }

    public void SendRetained(MessageEnvelope message, byte qos, bool noLocal = false, uint identifier = 0)
    {
        lock (_gate)
        {
            if (noLocal && Marks(message).Origin == ClientId) return;
            foreach (var p in MqttProperties.Read(message.Properties))
            {
                if (p.Id == MqttProperties.Qos) qos = Math.Min(qos, (byte)p.Number);
            }

            Add(message, Math.Min(qos, message.DeliveryQos), retain: true, identifier != 0 ? [identifier] : null);
        }
    }

    private static (bool Retained, string? Origin) Marks(MessageEnvelope message)
    {
        if (message.Properties.IsEmpty) return (false, null);
        var retained = false;
        string? origin = null;
        foreach (var p in MqttProperties.Read(message.Properties))
        {
            retained |= p.Id == MqttProperties.Retained;
            if (p.Id == MqttProperties.Origin) origin = p.Text;
        }

        return (retained, origin);
    }

    /// <summary>The PUBLISH for the connection attached now; null when the message expired or is too large for it.</summary>
    private byte[]? Packet(string topic, byte[] payload, byte qos, bool retain, bool duplicate, ushort packetId, byte[] travelling, long publishedMs)
    {
        var properties = MqttProperties.ForDelivery(travelling, publishedMs, Now());
        if (properties is null) return null;
        if (_level != MqttCodec.ProtocolLevel5)
        {
            var plain = MqttCodec.BuildPublish(topic, payload, qos, retain, duplicate, packetId);
            return plain.Length > _maxPacket ? null : plain;
        }

        // A topic the client already knows by its alias is not sent again.
        var known = _aliases.TryGetValue(topic, out var alias);
        if (!known && _aliases.Count < _aliasMaximum) alias = (ushort)(_aliases.Count + 1);
        if (alias != 0) properties = [.. properties, .. MqttProperties.Join([MqttProperties.UInt16(MqttProperties.TopicAlias, alias)])];
        var packet = MqttCodec.BuildPublish5(known ? "" : topic, payload, qos, retain, duplicate, packetId, properties);
        if (packet.Length > _maxPacket) return null;
        if (alias != 0) _aliases[topic] = alias;
        return packet;
    }

    private void Add(MessageEnvelope envelope, byte qos, bool retain, List<uint>? identifiers = null)
    {
        var (topic, payload, travelling) = (envelope.Topic, envelope.Payload.ToArray(), envelope.Properties.ToArray());
        if (identifiers is not null)
        {
            // Kept with this client's copy, so that a redelivery names them too.
            travelling = [.. travelling, .. MqttProperties.Join(identifiers.Select(i => MqttProperties.Variable(MqttProperties.SubscriptionIdentifier, i)))];
        }
        if (MqttProperties.ForDelivery(travelling, envelope.TimestampMs, Now()) is null) return; // expired
        if (qos == 0)
        {
            if (_send is not null && Packet(topic, payload, 0, retain, false, 0, travelling, envelope.TimestampMs) is { } now) _send(now);
            return;
        }

        if (_pending.Count >= _maxPending)
        {
            // Full: the oldest message not sent yet makes room (the oldest of all when everything is in flight).
            var oldest = _pending.First!;
            while (oldest.Next is not null && oldest.Value.Sent)
            {
                oldest = oldest.Next;
            }

            _pending.Remove(oldest);
            Note($"D {oldest.Value.Sequence}\n");
        }

        var message = new Message
        {
            Sequence = ++_sequence, Topic = topic, Payload = payload, Qos = qos, Retain = retain,
            Properties = travelling, PublishedMs = travelling.Length == 0 ? 0 : envelope.TimestampMs,
        };
        _pending.AddLast(message);
        // On disk before the publisher is acknowledged.
        Note(MessageLine(message), durable: true);
        Pump();
    }

    /// <summary>Sends waiting messages, in order, while fewer than <see cref="Window"/> wait for an acknowledgement.</summary>
    private void Pump()
    {
        if (_send is null)
        {
            return; // offline: nothing to do, however long the queue is
        }

        var inFlight = 0;
        // Ids are given in order, so the messages that have one are at the front: at most a window of them.
        var used = new HashSet<ushort>();
        for (var node = _pending.First; node is { Value.PacketId: not 0 }; node = node.Next)
        {
            used.Add(node.Value.PacketId);
        }

        for (var node = _pending.First; node is not null;)
        {
            var (m, current) = (node.Value, node);
            node = node.Next;
            if (_send is null || inFlight >= _window)
            {
                return;
            }

            inFlight++;
            if (m.Sent)
            {
                continue;
            }

            var duplicate = m.PacketId != 0;
            if (!duplicate)
            {
                do
                {
                    _packetId = (ushort)((_packetId % 65535) + 1);
                }
                while (!used.Add(_packetId));

                m.PacketId = _packetId;
                Note($"P {m.Sequence} {m.PacketId}\n");
            }

            m.Sent = true;
            var bytes = m.Released
                ? MqttCodec.PacketIdOnly(MqttCodec.PubRel, m.PacketId, flags: 0x02)
                : Packet(m.Topic, m.Payload, m.Qos, m.Retain, duplicate, m.PacketId, m.Properties, m.PublishedMs);
            if (bytes is null)
            {
                // Expired while it waited, or larger than this client takes: it is dropped.
                _pending.Remove(current);
                Note($"D {m.Sequence}\n");
                inFlight--;
                continue;
            }

            if (!_send(bytes))
            {
                _send = null; // the connection is being closed
                return;
            }
        }
    }

    private LinkedListNode<Message>? Find(ushort packetId)
    {
        for (var node = _pending.First; node is not null; node = node.Next)
        {
            if (node.Value.PacketId == packetId) return node;
        }

        return null;
    }

    /// <summary>PUBACK (QoS 1) or PUBCOMP (QoS 2): the message is done.</summary>
    public void Complete(ushort packetId, byte qos)
    {
        lock (_gate)
        {
            if (Find(packetId) is { } node && node.Value.Qos == qos && (qos == 1 || node.Value.Released))
            {
                _pending.Remove(node);
                Note($"D {node.Value.Sequence}\n");
                Pump();
            }
        }
    }

    /// <summary>MQTT 5 PUBREC with an error: the client refused the message.</summary>
    public void Refused(ushort packetId)
    {
        lock (_gate)
        {
            if (Find(packetId) is { } node)
            {
                _pending.Remove(node);
                Note($"D {node.Value.Sequence}\n");
                Pump();
            }
        }
    }

    /// <summary>PUBREC (QoS 2): the client has the message; answer PUBREL.</summary>
    public void Received(ushort packetId)
    {
        lock (_gate)
        {
            if (Find(packetId) is { } node && node.Value.Qos == 2 && !node.Value.Released)
            {
                node.Value.Released = true;
                Note($"R {node.Value.Sequence}\n", durable: true);
            }

            _send?.Invoke(MqttCodec.PacketIdOnly(MqttCodec.PubRel, packetId, flags: 0x02));
        }
    }

    /// <summary>True when an inbound QoS 2 publish with this id has been received and not yet released.</summary>
    public bool HasInbound(ushort packetId)
    {
        lock (_gate) return _inbound.Contains(packetId);
    }

    public int InboundCount
    {
        get { lock (_gate) return _inbound.Count; }
    }

    public void AddInbound(ushort packetId)
    {
        lock (_gate)
        {
            if (_inbound.Add(packetId)) Note($"I {packetId}\n", durable: true);
        }
    }

    public void ReleaseInbound(ushort packetId)
    {
        lock (_gate)
        {
            if (_inbound.Remove(packetId)) Note($"J {packetId}\n", durable: true);
        }
    }

    /// <summary>Forgets the session and its journal.</summary>
    public void Delete()
    {
        lock (_gate)
        {
            _send = null;
            _journal?.Dispose();
            _journal = null;
            _subscriptions.Clear();
            _pending.Clear();
            if (_path is not null && File.Exists(_path)) File.Delete(_path);
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _send = null;
            _journal?.Dispose();
            _journal = null;
        }
    }
}
