using System.Buffers.Binary;
using System.Text;

namespace Macbeth.Protocol.Mqtt;

/// <summary>
/// MQTT 5 properties. A list of them is read from and written to packets; the ones that belong to a message travel with it
/// (<see cref="Core.MessageEnvelope.Properties"/>) as they are on the wire, plus two marks of this broker, never sent.
/// </summary>
internal static class MqttProperties
{
    public const byte PayloadFormat = 0x01, MessageExpiry = 0x02, ContentType = 0x03, ResponseTopic = 0x08, CorrelationData = 0x09,
        SubscriptionIdentifier = 0x0B, SessionExpiry = 0x11, AssignedClientId = 0x12, AuthenticationMethod = 0x15, AuthenticationData = 0x16,
        RequestResponseInformation = 0x19, ResponseInformation = 0x1A, WillDelay = 0x18,
        ReasonString = 0x1F, ReceiveMaximum = 0x21, TopicAliasMaximum = 0x22, TopicAlias = 0x23, MaximumQos = 0x24,
        UserProperty = 0x26, MaximumPacketSize = 0x27, SubscriptionIdentifierAvailable = 0x29, SharedSubscriptionAvailable = 0x2A;

    /// <summary>Mark of this broker: the publisher set the retain flag.</summary>
    public const byte Retained = 0xF0;

    /// <summary>Mark of this broker: client id of the publisher, kept when it may subscribe with "no local".</summary>
    public const byte Origin = 0xF1;

    /// <summary>Mark of this broker: QoS of a retained publish, when below 2.</summary>
    public const byte Qos = 0xF2;

    /// <summary>One property: its id and the bytes of its value, as on the wire.</summary>
    public readonly record struct Property(byte Id, ReadOnlyMemory<byte> Value)
    {
        public uint Number
        {
            get
            {
                var v = Value.Span;
                return v.Length switch
                {
                    1 => v[0],
                    2 => BinaryPrimitives.ReadUInt16BigEndian(v),
                    4 => BinaryPrimitives.ReadUInt32BigEndian(v),
                    _ => 0,
                };
            }
        }

        /// <summary>The text of a string property (after its two length bytes).</summary>
        public string Text => Encoding.UTF8.GetString(Value.Span[2..]);
    }

    /// <summary>Length in bytes of the value of property <paramref name="id"/> at the start of <paramref name="data"/>.</summary>
    private static int LengthOf(byte id, ReadOnlySpan<byte> data)
    {
        static int Prefixed(ReadOnlySpan<byte> d) =>
            d.Length >= 2 && d.Length >= 2 + BinaryPrimitives.ReadUInt16BigEndian(d)
                ? 2 + BinaryPrimitives.ReadUInt16BigEndian(d)
                : throw new MqttProtocolException("A property is shorter than it declares.");

        switch (id)
        {
            case PayloadFormat or 0x17 or 0x19 or MaximumQos or 0x25 or 0x28 or SubscriptionIdentifierAvailable or SharedSubscriptionAvailable or Qos:
                return 1;
            case 0x13 or ReceiveMaximum or TopicAliasMaximum or TopicAlias:
                return 2;
            case MessageExpiry or SessionExpiry or WillDelay or MaximumPacketSize:
                return 4;
            case ContentType or ResponseTopic or CorrelationData or AssignedClientId or AuthenticationMethod or 0x16 or 0x1A or 0x1C or ReasonString or Origin:
                return Prefixed(data);
            case UserProperty:
                var name = Prefixed(data);
                return name + Prefixed(data[name..]);
            case SubscriptionIdentifier:
                var n = 0;
                while (n < 4 && n < data.Length && (data[n] & 0x80) != 0) n++;
                return n + 1;
            case Retained:
                return 0;
            default:
                throw new MqttProtocolException($"Unknown property 0x{id:X2}.");
        }
    }

    /// <summary>The properties of a list already cut out of its packet (without the length in front).</summary>
    public static List<Property> Read(ReadOnlyMemory<byte> data)
    {
        var list = new List<Property>();
        var at = 0;
        while (at < data.Length)
        {
            var id = data.Span[at++];
            var length = LengthOf(id, data.Span[at..]);
            if (at + length > data.Length) throw new MqttProtocolException("A property is shorter than it declares.");
            var property = new Property(id, data.Slice(at, length));
            if (id is not (UserProperty or SubscriptionIdentifier) && list.Any(p => p.Id == id)) throw new MqttProtocolException($"Property 0x{id:X2} appears twice.");
            list.Add(property);
            at += length;
        }

        return list;
    }

    public static uint? Number(this List<Property> list, byte id)
    {
        foreach (var p in list)
        {
            if (p.Id == id) return p.Number;
        }

        return null;
    }

    public static byte[] Join(IEnumerable<Property> properties)
    {
        var bytes = new List<byte>();
        foreach (var p in properties)
        {
            bytes.Add(p.Id);
            bytes.AddRange(p.Value.Span);
        }

        return [.. bytes];
    }

    public static Property Byte(byte id, byte value) => new(id, new[] { value });

    /// <summary>A variable byte integer property (subscription identifiers).</summary>
    public static Property Variable(byte id, uint value)
    {
        var bytes = new List<byte>(4);
        do
        {
            var digit = (byte)(value % 128);
            value /= 128;
            bytes.Add(value > 0 ? (byte)(digit | 0x80) : digit);
        }
        while (value > 0);

        return new(id, bytes.ToArray());
    }

    public static uint ReadVariable(Property property)
    {
        uint value = 0;
        var shift = 0;
        foreach (var digit in property.Value.Span)
        {
            value |= (uint)(digit & 0x7F) << shift;
            shift += 7;
        }

        return value;
    }

    public static Property UInt16(byte id, ushort value)
    {
        var bytes = new byte[2];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, value);
        return new(id, bytes);
    }

    public static Property UInt32(byte id, uint value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        return new(id, bytes);
    }

    public static Property String(byte id, string value)
    {
        var text = Encoding.UTF8.GetBytes(value);
        var bytes = new byte[2 + text.Length];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, (ushort)text.Length);
        text.CopyTo(bytes, 2);
        return new(id, bytes);
    }

    /// <summary>Those of a publish or a will that the subscribers receive.</summary>
    public static IEnumerable<Property> Forwarded(IEnumerable<Property> properties) =>
        properties.Where(p => p.Id is PayloadFormat or MessageExpiry or ContentType or ResponseTopic or CorrelationData or UserProperty);

    /// <summary>The properties of a message as they go to one subscriber; null when the message has expired.</summary>
    public static byte[]? ForDelivery(ReadOnlyMemory<byte> travelling, long publishedMs, long nowMs)
    {
        if (travelling.IsEmpty) return [];
        var list = Read(travelling);
        list.RemoveAll(p => p.Id is Retained or Origin or Qos);
        var index = list.FindIndex(p => p.Id == MessageExpiry);
        if (index >= 0)
        {
            var left = list[index].Number - Math.Max(0, (nowMs - publishedMs) / 1000);
            if (left <= 0) return null;
            list[index] = UInt32(MessageExpiry, (uint)left);
        }

        return Join(list);
    }
}
