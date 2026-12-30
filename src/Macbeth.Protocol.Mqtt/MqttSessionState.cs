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
        public ushort PacketId; // 0 until sent for the first time
        public bool Released;   // PUBREC received: only PUBREL is left to do
        public bool Sent;       // sent on the current connection
    }

    private readonly object _gate = new();
    private readonly Dictionary<string, byte> _subscriptions = new(StringComparer.Ordinal);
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
                case "S" when f.Length == 3:
                    state._subscriptions[Decode(f[1])] = byte.Parse(f[2], CultureInfo.InvariantCulture);
                    break;
                case "X" when f.Length == 2:
                    state._subscriptions.Remove(Decode(f[1]));
                    break;
                case "M" when f.Length == 6:
                    var message = new Message
                    {
                        Sequence = long.Parse(f[1], CultureInfo.InvariantCulture), Qos = byte.Parse(f[2], CultureInfo.InvariantCulture),
                        Retain = f[3] == "1", Topic = Decode(f[4]), Payload = Convert.FromBase64String(f[5]),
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
        $"M {m.Sequence} {m.Qos} {(m.Retain ? 1 : 0)} {Encode(m.Topic)} {Convert.ToBase64String(m.Payload)}\n";

    /// <summary>Writes the current state as a new journal, atomically.</summary>
    private void Rewrite()
    {
        if (_path is null)
        {
            return;
        }

        var text = new StringBuilder($"C {Encode(ClientId)} {(User is null ? "-" : "=" + Encode(User))}\n");
        foreach (var (filter, qos) in _subscriptions)
        {
            text.Append($"S {Encode(filter)} {qos}\n");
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
    public void Attach(object owner, Func<byte[], bool> send)
    {
        lock (_gate)
        {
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
    public bool Subscribe(string filter, byte qos, int limit)
    {
        lock (_gate)
        {
            if (_subscriptions.Count >= limit && !_subscriptions.ContainsKey(filter))
            {
                return false;
            }

            _subscriptions[filter] = qos;
            Note($"S {Encode(filter)} {qos}\n", durable: true);
            return true;
        }
    }

    public void Unsubscribe(string filter)
    {
        lock (_gate)
        {
            if (_subscriptions.Remove(filter))
            {
                Note($"X {Encode(filter)}\n", durable: true);
            }
        }
    }

    /// <summary>A message published on the broker: kept and sent if a subscription matches.</summary>
    public void Offer(MessageEnvelope message)
    {
        lock (_gate)
        {
            byte qos = 0;
            var matched = false;
            foreach (var (filter, granted) in _subscriptions)
            {
                if (TopicMatcher.Matches(filter, message.Topic))
                {
                    matched = true;
                    qos = Math.Max(qos, granted);
                }
            }

            if (matched)
            {
                Add(message.Topic, message.Payload.ToArray(), Math.Min(qos, message.DeliveryQos), retain: false);
            }
        }
    }

    public void SendRetained(MessageEnvelope message, byte qos)
    {
        lock (_gate)
        {
            Add(message.Topic, message.Payload.ToArray(), Math.Min(qos, message.DeliveryQos), retain: true);
        }
    }

    private void Add(string topic, byte[] payload, byte qos, bool retain)
    {
        if (qos == 0)
        {
            _send?.Invoke(MqttCodec.BuildPublish(topic, payload, 0, retain, duplicate: false, 0));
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

        var message = new Message { Sequence = ++_sequence, Topic = topic, Payload = payload, Qos = qos, Retain = retain };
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

        foreach (var m in _pending)
        {
            if (_send is null || inFlight >= Window)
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
                : MqttCodec.BuildPublish(m.Topic, m.Payload, m.Qos, m.Retain, duplicate, m.PacketId);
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
