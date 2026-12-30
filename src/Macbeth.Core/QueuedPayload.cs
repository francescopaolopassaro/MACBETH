using System.Buffers.Binary;

namespace Macbeth.Core;

/// <summary>
/// A message published over AMQP with properties is stored with its exchange, routing key and properties in front of
/// the body: the magic, two short strings, a long string, then the body. Consumers of other protocols get the body.
/// </summary>
public static class QueuedPayload
{
    public static ReadOnlySpan<byte> Magic => "\0MBQ1"u8;

    /// <summary>The body, or the payload as it is when there is nothing in front of it.</summary>
    public static ReadOnlyMemory<byte> Body(ReadOnlyMemory<byte> payload)
    {
        var bytes = payload.Span;
        if (!bytes.StartsWith(Magic)) return payload;
        var at = Magic.Length;
        for (var i = 0; i < 2; i++)
        {
            if (at >= bytes.Length) return payload;
            at += 1 + bytes[at];
        }

        if (at > bytes.Length - 4) return payload;
        var properties = BinaryPrimitives.ReadUInt32BigEndian(bytes[at..]);
        at += 4;
        return properties <= (uint)(bytes.Length - at) ? payload[(at + (int)properties)..] : payload;
    }
}
