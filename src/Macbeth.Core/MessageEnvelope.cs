namespace Macbeth.Core;

/// <summary>
/// Canonical message envelope shared by every MACBETH engine (stream, queue, MQTT facade).
/// The payload is opaque bytes: MACBETH never interprets it.
/// </summary>
/// <param name="Topic">Concrete topic name (no wildcards), e.g. <c>sensors/room1/temp</c>.</param>
/// <param name="Payload">Opaque application payload.</param>
/// <param name="TimestampMs">Producer timestamp, Unix epoch milliseconds (UTC).</param>
/// <param name="Key">Optional partitioning / compaction key. <c>null</c> means "no key".</param>
public sealed record MessageEnvelope(
    string Topic,
    ReadOnlyMemory<byte> Payload,
    long TimestampMs,
    string? Key = null)
{
    /// <summary>Highest MQTT QoS to deliver this publish with. Not stored in the log.</summary>
    public byte DeliveryQos { get; init; } = 2;
}
