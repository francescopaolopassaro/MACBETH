using System.Text;

namespace Macbeth.Protocol.Mqtt;

/// <summary>Raised for malformed or unsupported MQTT packets. The connection is closed.</summary>
public sealed class MqttProtocolException(string message) : Exception(message)
{
    /// <summary>The reason code an MQTT 5 client is given: 0x82, protocol error, unless said otherwise.</summary>
    public byte Reason { get; init; } = 0x82;
}

/// <summary>A packet as read from the wire: control type, flags nibble and body (without the fixed header).</summary>
public readonly record struct RawPacket(byte Type, byte Flags, byte[] Body);

public sealed record ConnectPacket(
    byte ProtocolLevel,
    bool CleanSession,
    ushort KeepAliveSeconds,
    string ClientId,
    string? WillTopic,
    byte[]? WillPayload,
    byte WillQos,
    bool WillRetain,
    string? Username,
    string? Password)
{
    /// <summary>MQTT 5: the properties of CONNECT, as on the wire.</summary>
    public ReadOnlyMemory<byte> Properties { get; init; }

    /// <summary>MQTT 5: the properties of the will, as on the wire.</summary>
    public ReadOnlyMemory<byte> WillProperties { get; init; }
}

public sealed record PublishPacket(string Topic, ushort? PacketId, byte[] Payload, byte Qos, bool Retain, bool Duplicate)
{
    /// <summary>MQTT 5: the properties of PUBLISH, as on the wire.</summary>
    public ReadOnlyMemory<byte> Properties { get; init; }
}

public sealed record SubscribeRequest(string Filter, byte RequestedQos)
{
    /// <summary>MQTT 5: the whole options byte (no local, retain as published, retain handling).</summary>
    public byte Options { get; init; }
}

/// <summary>MQTT control packet codec: 3.1.1 (protocol level 4) and 5.</summary>
public static class MqttCodec
{
    public const byte Connect = 1;
    public const byte ConnAck = 2;
    public const byte Publish = 3;
    public const byte PubAck = 4;
    public const byte PubRec = 5;
    public const byte PubRel = 6;
    public const byte PubComp = 7;
    public const byte Subscribe = 8;
    public const byte SubAck = 9;
    public const byte Unsubscribe = 10;
    public const byte UnsubAck = 11;
    public const byte PingReq = 12;
    public const byte PingResp = 13;
    public const byte Disconnect = 14;
    public const byte Auth = 15;

    public const byte ProtocolLevel311 = 4;
    public const byte ProtocolLevel5 = 5;

    /// <summary>MQTT 5 CONNACK: reason code and properties (without their length).</summary>
    internal static byte[] BuildConnAck5(bool sessionPresent, byte reason, ReadOnlySpan<byte> properties)
    {
        var length = EncodeRemainingLength(properties.Length);
        var body = new byte[2 + length.Length + properties.Length];
        body[0] = (byte)(sessionPresent ? 1 : 0);
        body[1] = reason;
        length.CopyTo(body, 2);
        properties.CopyTo(body.AsSpan(2 + length.Length));
        return Frame(ConnAck, 0, body);
    }

    /// <summary>MQTT 5 SUBACK and UNSUBACK: no properties, one reason code for each filter.</summary>
    internal static byte[] BuildAck5(byte type, ushort packetId, ReadOnlySpan<byte> reasons)
    {
        var body = new byte[3 + reasons.Length];
        body[0] = (byte)(packetId >> 8);
        body[1] = (byte)packetId;
        reasons.CopyTo(body.AsSpan(3));
        return Frame(type, 0, body);
    }

    /// <summary>MQTT 5 PUBACK or PUBREC with a reason code.</summary>
    internal static byte[] BuildAckWithReason(byte type, ushort packetId, byte reason) =>
        Frame(type, 0, [(byte)(packetId >> 8), (byte)packetId, reason]);

    /// <summary>MQTT 5 AUTH: reason code and properties (without their length).</summary>
    internal static byte[] BuildAuth(byte reason, ReadOnlySpan<byte> properties) =>
        Frame(Auth, 0, [reason, .. EncodeRemainingLength(properties.Length), .. properties]);

    internal static byte[] BuildDisconnect(byte reason) => Frame(Disconnect, 0, [reason]);

    /// <summary>A PUBLISH of MQTT 5: <paramref name="properties"/> without their length.</summary>
    internal static byte[] BuildPublish5(string topic, ReadOnlySpan<byte> payload, byte qos, bool retain, bool duplicate, ushort packetId, ReadOnlySpan<byte> properties)
    {
        var length = EncodeRemainingLength(properties.Length);
        var rest = new byte[length.Length + properties.Length + payload.Length];
        length.CopyTo(rest, 0);
        properties.CopyTo(rest.AsSpan(length.Length));
        payload.CopyTo(rest.AsSpan(length.Length + properties.Length));
        return BuildPublish(topic, rest, qos, retain, duplicate, packetId);
    }

    // ---------- framing ----------

    /// <summary>Reads one complete packet. Throws <see cref="EndOfStreamException"/> when the peer closes the connection.</summary>
    public static async ValueTask<RawPacket> ReadPacketAsync(Stream stream, int maxPacketBytes, CancellationToken cancellationToken)
    {
        var first = await ReadByteAsync(stream, cancellationToken).ConfigureAwait(false);

        var multiplier = 1;
        var length = 0;
        byte encoded;
        do
        {
            encoded = await ReadByteAsync(stream, cancellationToken).ConfigureAwait(false);
            length += (encoded & 0x7F) * multiplier;
            multiplier *= 128;
            if (multiplier > 128 * 128 * 128)
            {
                throw new MqttProtocolException("Malformed remaining length.");
            }
        }
        while ((encoded & 0x80) != 0);

        if (length > maxPacketBytes)
        {
            throw new MqttProtocolException($"Packet of {length} bytes exceeds the {maxPacketBytes} byte limit.") { Reason = 0x95 };
        }

        var body = new byte[length];
        await stream.ReadExactlyAsync(body, cancellationToken).ConfigureAwait(false);
        return new RawPacket((byte)(first >> 4), (byte)(first & 0x0F), body);
    }

    /// <summary>Builds a complete packet: fixed header, variable-length remaining length, body.</summary>
    public static byte[] Frame(byte type, byte flags, ReadOnlySpan<byte> body)
    {
        var lengthBytes = EncodeRemainingLength(body.Length);
        var result = new byte[1 + lengthBytes.Length + body.Length];
        result[0] = (byte)((type << 4) | (flags & 0x0F));
        lengthBytes.CopyTo(result, 1);
        body.CopyTo(result.AsSpan(1 + lengthBytes.Length));
        return result;
    }

    // ---------- outgoing packets ----------

    public static byte[] BuildConnAck(bool sessionPresent, byte returnCode) =>
        Frame(ConnAck, 0, [(byte)(sessionPresent ? 1 : 0), returnCode]);

    public static byte[] PacketIdOnly(byte type, ushort packetId, byte flags = 0) =>
        Frame(type, flags, [(byte)(packetId >> 8), (byte)packetId]);

    public static byte[] BuildSubAck(ushort packetId, ReadOnlySpan<byte> returnCodes)
    {
        var body = new byte[2 + returnCodes.Length];
        body[0] = (byte)(packetId >> 8);
        body[1] = (byte)packetId;
        returnCodes.CopyTo(body.AsSpan(2));
        return Frame(SubAck, 0, body);
    }

    public static byte[] BuildPingResp() => Frame(PingResp, 0, ReadOnlySpan<byte>.Empty);

    public static byte[] BuildPublish(string topic, ReadOnlySpan<byte> payload, byte qos, bool retain, bool duplicate, ushort packetId)
    {
        var topicBytes = Encoding.UTF8.GetBytes(topic);
        var bodyLength = 2 + topicBytes.Length + (qos > 0 ? 2 : 0) + payload.Length;
        var body = new byte[bodyLength];
        var p = 0;
        body[p++] = (byte)(topicBytes.Length >> 8);
        body[p++] = (byte)topicBytes.Length;
        topicBytes.CopyTo(body.AsSpan(p));
        p += topicBytes.Length;
        if (qos > 0)
        {
            body[p++] = (byte)(packetId >> 8);
            body[p++] = (byte)packetId;
        }

        payload.CopyTo(body.AsSpan(p));

        byte flags = (byte)((qos & 0x03) << 1);
        if (retain)
        {
            flags |= 0x01;
        }

        if (duplicate)
        {
            flags |= 0x08;
        }

        return Frame(Publish, flags, body);
    }

    // ---------- incoming packets ----------

    public static ConnectPacket ParseConnect(byte[] body)
    {
        var reader = new BodyReader(body);
        var protocolName = reader.ReadString();
        var level = reader.ReadByte();
        if (protocolName != "MQTT")
        {
            throw new MqttProtocolException($"Unknown protocol name '{protocolName}'.");
        }

        var flags = reader.ReadByte();
        if ((flags & 0x01) != 0)
        {
            throw new MqttProtocolException("Reserved bit in CONNECT flags must be zero.");
        }

        var keepAlive = reader.ReadUInt16();
        var properties = level == ProtocolLevel5 ? reader.ReadProperties() : default;
        var clientId = reader.ReadString();
        ReadOnlyMemory<byte> willProperties = default;

        string? willTopic = null;
        byte[]? willPayload = null;
        var willQos = (byte)((flags >> 3) & 0x03);
        var willRetain = (flags & 0x20) != 0;
        if ((flags & 0x04) != 0)
        {
            if (level == ProtocolLevel5) willProperties = reader.ReadProperties();
            willTopic = reader.ReadString();
            willPayload = reader.ReadLengthPrefixedBytes();
        }

        string? username = (flags & 0x80) != 0 ? reader.ReadString() : null;
        string? password = (flags & 0x40) != 0 ? Encoding.UTF8.GetString(reader.ReadLengthPrefixedBytes()) : null;

        return new ConnectPacket(
            level,
            (flags & 0x02) != 0,
            keepAlive,
            clientId,
            willTopic,
            willPayload,
            willQos,
            willRetain,
            username,
            password)
        {
            Properties = properties,
            WillProperties = willProperties,
        };
    }

    public static PublishPacket ParsePublish(byte flags, byte[] body) => ParsePublish(flags, body, ProtocolLevel311);

    public static PublishPacket ParsePublish(byte flags, byte[] body, byte protocolLevel)
    {
        var qos = (byte)((flags >> 1) & 0x03);
        if (qos == 3)
        {
            throw new MqttProtocolException("QoS 3 is not valid.");
        }

        var reader = new BodyReader(body);
        var topic = reader.ReadString();
        ushort? packetId = qos > 0 ? reader.ReadUInt16() : null;
        var properties = protocolLevel == ProtocolLevel5 ? reader.ReadProperties() : default;
        var payload = reader.ReadRemaining();
        return new PublishPacket(topic, packetId, payload, qos, (flags & 0x01) != 0, (flags & 0x08) != 0) { Properties = properties };
    }

    public static (ushort PacketId, List<SubscribeRequest> Requests) ParseSubscribe(byte[] body) => ParseSubscribe(body, ProtocolLevel311, out _);

    internal static (ushort PacketId, List<SubscribeRequest> Requests) ParseSubscribe(byte[] body, byte protocolLevel, out ReadOnlyMemory<byte> properties)
    {
        var reader = new BodyReader(body);
        var packetId = reader.ReadUInt16();
        properties = protocolLevel == ProtocolLevel5 ? reader.ReadProperties() : default;
        var requests = new List<SubscribeRequest>();
        while (!reader.IsAtEnd)
        {
            var filter = reader.ReadString();
            var options = reader.ReadByte();
            if (protocolLevel != ProtocolLevel5)
            {
                requests.Add(new SubscribeRequest(filter, options));
                continue;
            }

            if ((options & 0xC0) != 0 || (options & 0x03) == 3 || (options & 0x30) == 0x30)
            {
                throw new MqttProtocolException("Invalid subscription options.");
            }

            requests.Add(new SubscribeRequest(filter, (byte)(options & 0x03)) { Options = options });
        }

        if (requests.Count == 0)
        {
            throw new MqttProtocolException("SUBSCRIBE must contain at least one filter.");
        }

        return (packetId, requests);
    }

    public static (ushort PacketId, List<string> Filters) ParseUnsubscribe(byte[] body) => ParseUnsubscribe(body, ProtocolLevel311);

    internal static (ushort PacketId, List<string> Filters) ParseUnsubscribe(byte[] body, byte protocolLevel)
    {
        var reader = new BodyReader(body);
        var packetId = reader.ReadUInt16();
        if (protocolLevel == ProtocolLevel5) reader.ReadProperties();
        var filters = new List<string>();
        while (!reader.IsAtEnd)
        {
            filters.Add(reader.ReadString());
        }

        return (packetId, filters);
    }

    public static ushort ReadPacketId(byte[] body) => new BodyReader(body).ReadUInt16();

    // ---------- helpers ----------

    private static async ValueTask<byte> ReadByteAsync(Stream stream, CancellationToken cancellationToken)
    {
        var buffer = new byte[1];
        await stream.ReadExactlyAsync(buffer, cancellationToken).ConfigureAwait(false);
        return buffer[0];
    }

    private static byte[] EncodeRemainingLength(int length)
    {
        if (length > 268_435_455)
        {
            throw new ArgumentOutOfRangeException(nameof(length), "MQTT remaining length is limited to 268,435,455 bytes.");
        }

        var bytes = new List<byte>(4);
        do
        {
            var digit = (byte)(length % 128);
            length /= 128;
            if (length > 0)
            {
                digit |= 0x80;
            }

            bytes.Add(digit);
        }
        while (length > 0);

        return bytes.ToArray();
    }

    /// <summary>Sequential reader over a packet body with bounds checks.</summary>
    private sealed class BodyReader(byte[] data)
    {
        private int _position;

        public bool IsAtEnd => _position >= data.Length;

        public byte ReadByte()
        {
            Require(1);
            return data[_position++];
        }

        public ushort ReadUInt16()
        {
            Require(2);
            var value = (ushort)((data[_position] << 8) | data[_position + 1]);
            _position += 2;
            return value;
        }

        public string ReadString()
        {
            var length = ReadUInt16();
            Require(length);
            var text = Encoding.UTF8.GetString(data, _position, length);
            _position += length;
            return text;
        }

        public byte[] ReadLengthPrefixedBytes()
        {
            var length = ReadUInt16();
            Require(length);
            var bytes = data.AsSpan(_position, length).ToArray();
            _position += length;
            return bytes;
        }

        /// <summary>An MQTT 5 property list: its length as a variable integer, then the properties.</summary>
        public byte[] ReadProperties()
        {
            var length = 0;
            var shift = 0;
            byte digit;
            do
            {
                if (shift > 21) throw new MqttProtocolException("Malformed property length.");
                digit = ReadByte();
                length |= (digit & 0x7F) << shift;
                shift += 7;
            }
            while ((digit & 0x80) != 0);

            Require(length);
            var bytes = data.AsSpan(_position, length).ToArray();
            _position += length;
            return bytes;
        }

        public byte[] ReadRemaining()
        {
            var bytes = data.AsSpan(_position).ToArray();
            _position = data.Length;
            return bytes;
        }

        private void Require(int count)
        {
            if (count < 0 || _position + count > data.Length)
            {
                throw new MqttProtocolException("Packet body is shorter than its fields declare.");
            }
        }
    }
}
