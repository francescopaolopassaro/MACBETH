using Macbeth.Core;

namespace Macbeth.Storage.Log;

/// <summary>A message as persisted in a partition log, together with its assigned offset.</summary>
public sealed record LogRecord(long Offset, MessageEnvelope Envelope);

/// <summary>Tuning knobs for a <see cref="PartitionLog"/>.</summary>
public sealed class PartitionLogOptions
{
    /// <summary>A segment is rolled once appending would exceed this size.</summary>
    public long SegmentMaxBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>Distance in bytes between sparse index entries.</summary>
    public int IndexIntervalBytes { get; init; } = 4096;

    /// <summary>Upper bound for a single encoded record body (protects recovery from corrupt lengths).</summary>
    public int MaxRecordBodyBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>When true, every append is fsynced before returning (durable, slower).</summary>
    public bool FlushOnAppend { get; init; } = true;
}
