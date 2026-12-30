using System.Buffers.Binary;
using System.Text;

namespace Macbeth.Protocol.Amqp;

internal sealed class AmqpException(ushort code, string text, bool closesConnection = false) : Exception(text)
{
    public ushort Code { get; } = code;

    public bool ClosesConnection { get; } = closesConnection;

    public static AmqpException NotFound(string what) => new(404, "NOT_FOUND - " + what);

    public static AmqpException Precondition(string what) => new(406, "PRECONDITION_FAILED - " + what);

    public static AmqpException Refused(string what) => new(403, "ACCESS_REFUSED - " + what);

    public static AmqpException NotImplemented(string what) => new(540, "NOT_IMPLEMENTED - " + what, closesConnection: true);

    public static AmqpException Syntax(string what) => new(502, "SYNTAX_ERROR - " + what, closesConnection: true);
}

internal readonly record struct Frame(byte Type, ushort Channel, byte[] Payload)
{
    public const byte Method = 1, Header = 2, Body = 3, Heartbeat = 8, End = 0xCE;
}

/// <summary>Reads the values of a method or of a content header. Anything short is a syntax error.</summary>
internal sealed class WireReader(byte[] data, int start = 0)
{
    private int _at = start;

    public int Position => _at;

    private ReadOnlySpan<byte> Take(int count)
    {
        if (count < 0 || count > data.Length - _at) throw AmqpException.Syntax("frame too short");
        var span = data.AsSpan(_at, count);
        _at += count;
        return span;
    }

    public byte Octet() => Take(1)[0];

    public ushort Short() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));

    public uint Long() => BinaryPrimitives.ReadUInt32BigEndian(Take(4));

    public ulong LongLong() => BinaryPrimitives.ReadUInt64BigEndian(Take(8));

    public string ShortString() => Encoding.UTF8.GetString(Take(Octet()));

    public byte[] LongBytes() => Take(checked((int)Math.Min(Long(), int.MaxValue))).ToArray();

    /// <summary>A field table. Values are strings, numbers, booleans, nested tables, lists or null.</summary>
    public Dictionary<string, object?> Table(int depth = 0)
    {
        var body = new WireReader(LongBytes());
        var table = new Dictionary<string, object?>(StringComparer.Ordinal);
        while (body._at < body.Length)
        {
            var name = body.ShortString();
            table[name] = body.Value(depth);
        }

        return table;
    }

    private int Length => data.Length;

    private object? Value(int depth)
    {
        if (depth > 8) throw AmqpException.Syntax("table nested too deeply");
        switch ((char)Octet())
        {
            case 't': return Octet() != 0;
            case 'b': return (long)(sbyte)Octet();
            case 'B': return (long)Octet();
            case 's': return (long)(short)Short();
            case 'u': return (long)Short();
            case 'I': return (long)(int)Long();
            case 'i': return (long)Long();
            case 'l': return (long)LongLong();
            case 'T': return (long)LongLong();
            case 'f': return (double)BitConverter.Int32BitsToSingle((int)Long());
            case 'd': return BitConverter.Int64BitsToDouble((long)LongLong());
            case 'D':
                var scale = Octet();
                return (int)Long() / Math.Pow(10, scale);
            case 'S':
            case 'x': return Encoding.UTF8.GetString(LongBytes());
            case 'F': return Table(depth + 1);
            case 'A':
                var items = new WireReader(LongBytes());
                var list = new List<object?>();
                while (items._at < items.Length) list.Add(items.Value(depth + 1));
                return list;
            case 'V': return null;
            default: throw AmqpException.Syntax("unknown field type");
        }
    }
}

internal sealed class WireWriter
{
    private readonly MemoryStream _stream = new();

    public static WireWriter Method(ushort classId, ushort methodId) => new WireWriter().Short(classId).Short(methodId);

    public WireWriter Octet(byte value)
    {
        _stream.WriteByte(value);
        return this;
    }

    public WireWriter Short(ushort value)
    {
        Span<byte> b = stackalloc byte[2];
        BinaryPrimitives.WriteUInt16BigEndian(b, value);
        _stream.Write(b);
        return this;
    }

    public WireWriter Long(uint value)
    {
        Span<byte> b = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(b, value);
        _stream.Write(b);
        return this;
    }

    public WireWriter LongLong(ulong value)
    {
        Span<byte> b = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(b, value);
        _stream.Write(b);
        return this;
    }

    public WireWriter ShortString(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        var length = Math.Min(bytes.Length, 255);
        Octet((byte)length);
        _stream.Write(bytes, 0, length);
        return this;
    }

    public WireWriter LongString(ReadOnlySpan<byte> value)
    {
        Long((uint)value.Length);
        _stream.Write(value);
        return this;
    }

    public WireWriter Bytes(ReadOnlySpan<byte> value)
    {
        _stream.Write(value);
        return this;
    }

    /// <summary>A table of strings, booleans and nested tables.</summary>
    public WireWriter Table(IReadOnlyDictionary<string, object> table)
    {
        var body = new WireWriter();
        foreach (var (name, value) in table)
        {
            body.ShortString(name);
            switch (value)
            {
                case bool flag: body.Octet((byte)'t').Octet(flag ? (byte)1 : (byte)0); break;
                case string text: body.Octet((byte)'S').LongString(Encoding.UTF8.GetBytes(text)); break;
                case IReadOnlyDictionary<string, object> nested: body.Octet((byte)'F').Table(nested); break;
                default: throw new InvalidOperationException("Unsupported table value.");
            }
        }

        return LongString(body.ToArray());
    }

    public byte[] ToArray() => _stream.ToArray();
}

/// <summary>
/// What a queue stores for a message of AMQP: the body alone when nothing else has to be remembered (so other
/// protocols read it as it is), otherwise the body with its exchange, routing key and properties in front.
/// </summary>
internal sealed record Content(string Exchange, string RoutingKey, byte[] Properties, byte[] Body)
{
    private static ReadOnlySpan<byte> Magic => Macbeth.Core.QueuedPayload.Magic;

    /// <summary>Property flags and values of a message without properties.</summary>
    public static readonly byte[] NoProperties = [0, 0];

    private const int DeliveryMode = 1 << 12;

    public byte[] Encode(string queue)
    {
        var flags = BinaryPrimitives.ReadUInt16BigEndian(Properties);
        if (Exchange.Length == 0 && RoutingKey == queue && (flags & ~DeliveryMode) == 0 && !Body.AsSpan().StartsWith(Magic)) return Body;
        return new WireWriter().Bytes(Magic).ShortString(Exchange).ShortString(RoutingKey).LongString(Properties).Bytes(Body).ToArray();
    }

    public static Content Decode(string topic, ReadOnlyMemory<byte> payload)
    {
        if (payload.Span.StartsWith(Magic))
        {
            try
            {
                var bytes = payload.ToArray();
                var reader = new WireReader(bytes, Magic.Length);
                var exchange = reader.ShortString();
                var key = reader.ShortString();
                var properties = reader.LongBytes();
                if (properties.Length >= 2) return new Content(exchange, key, properties, bytes[reader.Position..]);
            }
            catch (AmqpException)
            {
                // not one of ours after all
            }
        }

        return new Content(string.Empty, topic, NoProperties, payload.ToArray());
    }
}

/// <summary>The properties the broker itself looks at.</summary>
internal readonly record struct Properties(Dictionary<string, object?>? Headers, int Priority, string? Expiration)
{
    public static Properties Read(byte[] data)
    {
        var reader = new WireReader(data);
        var flags = reader.Short();
        if ((flags & 1) != 0) throw AmqpException.Syntax("property flags");
        Dictionary<string, object?>? headers = null;
        var priority = 0;
        string? expiration = null;
        if ((flags & (1 << 15)) != 0) reader.ShortString(); // content-type
        if ((flags & (1 << 14)) != 0) reader.ShortString(); // content-encoding
        if ((flags & (1 << 13)) != 0) headers = reader.Table();
        if ((flags & (1 << 12)) != 0) reader.Octet(); // delivery-mode
        if ((flags & (1 << 11)) != 0) priority = reader.Octet();
        if ((flags & (1 << 10)) != 0) reader.ShortString(); // correlation-id
        if ((flags & (1 << 9)) != 0) reader.ShortString(); // reply-to
        if ((flags & (1 << 8)) != 0) expiration = reader.ShortString();
        return new Properties(headers, Math.Min(priority, 9), expiration);
    }
}
