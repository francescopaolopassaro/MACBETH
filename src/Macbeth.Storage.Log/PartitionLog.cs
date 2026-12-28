using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Macbeth.Core;

namespace Macbeth.Storage.Log;

/// <summary>
/// Append-only, segmented log for a single partition.
/// <para>
/// Frame layout (little-endian): <c>int32 bodyLength | uint32 crc32c(body) | body</c>, where body is
/// <c>int64 offset | int64 timestampMs | int32 keyLength (-1 = null) | key | uint16 topicLength | topic | payload</c>.
/// </para>
/// <para>
/// Recovery scans every segment, validates CRC and offset continuity, truncates a torn tail and drops
/// anything after the first corrupt frame, so a <c>kill -9</c> never leaves a half-written record visible.
/// </para>
/// </summary>
public sealed class PartitionLog : IDisposable
{
    private const int HeaderLength = 8;
    private const int MinBodyLength = 8 + 8 + 4 + 2;

    private readonly string _directory;
    private readonly PartitionLogOptions _options;
    private readonly List<Segment> _segments = [];
    private readonly object _gate = new();
    private FileStream? _active;
    private long _nextOffset;
    private bool _disposed;

    public PartitionLog(string directory, PartitionLogOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        _directory = directory;
        _options = options ?? new PartitionLogOptions();
        Directory.CreateDirectory(directory);
        Recover();
    }

    /// <summary>Offset that the next appended record will receive.</summary>
    public long NextOffset
    {
        get { lock (_gate) { return _nextOffset; } }
    }

    /// <summary>Lowest offset still stored (retention may raise it in later iterations).</summary>
    public long EarliestOffset
    {
        get { lock (_gate) { return _segments.Count == 0 ? 0 : _segments[0].BaseOffset; } }
    }

    /// <summary>Appends an envelope and returns the offset assigned to it.</summary>
    public long Append(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (!TopicMatcher.IsValidTopicName(envelope.Topic))
        {
            throw new ArgumentException("Topic must be a concrete topic name (no wildcards).", nameof(envelope));
        }

        var topicBytes = Encoding.UTF8.GetByteCount(envelope.Topic);
        if (topicBytes > ushort.MaxValue)
        {
            throw new ArgumentException("Topic is too long.", nameof(envelope));
        }

        var keyBytes = envelope.Key is null ? 0 : Encoding.UTF8.GetByteCount(envelope.Key);
        var bodyLength = MinBodyLength + keyBytes + topicBytes + envelope.Payload.Length;
        if (bodyLength > _options.MaxRecordBodyBytes)
        {
            throw new ArgumentException("Record exceeds MaxRecordBodyBytes.", nameof(envelope));
        }

        var frameLength = HeaderLength + bodyLength;

        lock (_gate)
        {
            ThrowIfDisposed();

            var active = _segments[^1];
            if (active.Size > 0 && active.Size + frameLength > _options.SegmentMaxBytes)
            {
                RollSegment(_nextOffset);
                active = _segments[^1];
            }

            var offset = _nextOffset;
            var frame = ArrayPool<byte>.Shared.Rent(frameLength);
            try
            {
                var body = frame.AsSpan(HeaderLength, bodyLength);
                var p = 0;
                BinaryPrimitives.WriteInt64LittleEndian(body[p..], offset);
                p += 8;
                BinaryPrimitives.WriteInt64LittleEndian(body[p..], envelope.TimestampMs);
                p += 8;
                BinaryPrimitives.WriteInt32LittleEndian(body[p..], envelope.Key is null ? -1 : keyBytes);
                p += 4;
                if (envelope.Key is not null)
                {
                    p += Encoding.UTF8.GetBytes(envelope.Key, body[p..]);
                }

                BinaryPrimitives.WriteUInt16LittleEndian(body[p..], (ushort)topicBytes);
                p += 2;
                p += Encoding.UTF8.GetBytes(envelope.Topic, body[p..]);
                envelope.Payload.Span.CopyTo(body[p..]);

                BinaryPrimitives.WriteInt32LittleEndian(frame, bodyLength);
                BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(4), Crc32C.HashToUInt32(body));

                _active!.Write(frame, 0, frameLength);
                _active.Flush(_options.FlushOnAppend);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(frame);
            }

            if (active.Index.Count == 0 || active.Size - active.LastIndexPosition >= _options.IndexIntervalBytes)
            {
                active.Index.Add((offset, active.Size));
                active.LastIndexPosition = active.Size;
            }

            active.Size += frameLength;
            active.NextOffset = offset + 1;
            _nextOffset = offset + 1;
            return offset;
        }
    }

    /// <summary>
    /// Reads up to <paramref name="maxCount"/> records with offset &gt;= <paramref name="fromOffset"/>.
    /// Returns an empty list when the offset is at or beyond the end of the log.
    /// </summary>
    public List<LogRecord> Read(long fromOffset, int maxCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromOffset);
        var results = new List<LogRecord>();
        if (maxCount <= 0)
        {
            return results;
        }

        lock (_gate)
        {
            ThrowIfDisposed();
            if (fromOffset >= _nextOffset)
            {
                return results;
            }

            for (var i = FindSegmentIndex(fromOffset); i < _segments.Count && results.Count < maxCount; i++)
            {
                var segment = _segments[i];
                if (segment.NextOffset <= fromOffset)
                {
                    continue;
                }

                ReadSegment(segment, fromOffset, maxCount, results);
            }
        }

        return results;
    }

    /// <summary>
    /// Returns the first offset whose timestamp is &gt;= <paramref name="timestampMs"/>, assuming timestamps
    /// grow with offsets. This is a linear scan; a persistent time index (.tidx) is planned.
    /// </summary>
    public long? FindOffsetByTimestamp(long timestampMs)
    {
        var offset = EarliestOffset;
        while (true)
        {
            var batch = Read(offset, 1024);
            if (batch.Count == 0)
            {
                return null;
            }

            foreach (var record in batch)
            {
                if (record.Envelope.TimestampMs >= timestampMs)
                {
                    return record.Offset;
                }
            }

            offset = batch[^1].Offset + 1;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _active?.Dispose();
            _active = null;
        }
    }

    private void Recover()
    {
        var files = Directory.EnumerateFiles(_directory, "*.log")
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToArray();

        for (var i = 0; i < files.Length; i++)
        {
            var name = Path.GetFileNameWithoutExtension(files[i]);
            if (!long.TryParse(name, NumberStyles.None, CultureInfo.InvariantCulture, out var baseOffset))
            {
                continue;
            }

            var segment = new Segment(baseOffset, files[i]);
            var truncated = Scan(segment);
            _segments.Add(segment);

            if (truncated)
            {
                // Everything after a torn or corrupt frame is unreachable without a gap: drop it.
                for (var j = i + 1; j < files.Length; j++)
                {
                    File.Delete(files[j]);
                }

                break;
            }
        }

        if (_segments.Count == 0)
        {
            RollSegment(0);
        }
        else
        {
            OpenActive(_segments[^1]);
        }

        _nextOffset = _segments[^1].NextOffset;
    }

    /// <summary>Validates a segment, rebuilds its sparse index and truncates a torn tail. Returns true if truncated.</summary>
    private bool Scan(Segment segment)
    {
        long validEnd;
        long length;
        var expected = segment.BaseOffset;
        var header = new byte[HeaderLength];

        using (var fs = new FileStream(segment.Path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 16, FileOptions.SequentialScan))
        {
            length = fs.Length;
            long pos = 0;
            while (length - pos >= HeaderLength)
            {
                fs.ReadExactly(header);
                var bodyLength = BinaryPrimitives.ReadInt32LittleEndian(header);
                var crc = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(4));
                if (bodyLength < MinBodyLength || bodyLength > _options.MaxRecordBodyBytes || length - pos - HeaderLength < bodyLength)
                {
                    break;
                }

                var body = new byte[bodyLength];
                fs.ReadExactly(body);
                if (Crc32C.HashToUInt32(body) != crc)
                {
                    break;
                }

                LogRecord record;
                try
                {
                    record = Decode(body);
                }
                catch (ArgumentOutOfRangeException)
                {
                    break;
                }

                if (record.Offset != expected)
                {
                    break;
                }

                if (segment.Index.Count == 0 || pos - segment.LastIndexPosition >= _options.IndexIntervalBytes)
                {
                    segment.Index.Add((record.Offset, pos));
                    segment.LastIndexPosition = pos;
                }

                pos += HeaderLength + bodyLength;
                expected++;
            }

            validEnd = pos;
        }

        segment.Size = validEnd;
        segment.NextOffset = expected;

        if (validEnd == length)
        {
            return false;
        }

        using var writer = new FileStream(segment.Path, FileMode.Open, FileAccess.Write, FileShare.None);
        writer.SetLength(validEnd);
        writer.Flush(true);
        return true;
    }

    private void RollSegment(long baseOffset)
    {
        _active?.Dispose();
        var segment = new Segment(baseOffset, Path.Combine(_directory, $"{baseOffset:D20}.log"));
        _segments.Add(segment);
        OpenActive(segment);
    }

    private void OpenActive(Segment segment)
    {
        _active?.Dispose();
        _active = new FileStream(segment.Path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.Read, 1 << 16);
        _active.Seek(0, SeekOrigin.End);
    }

    private int FindSegmentIndex(long offset)
    {
        for (var i = _segments.Count - 1; i > 0; i--)
        {
            if (_segments[i].BaseOffset <= offset)
            {
                return i;
            }
        }

        return 0;
    }

    private static long FindStartPosition(Segment segment, long offset)
    {
        var index = segment.Index;
        var lo = 0;
        var hi = index.Count - 1;
        var found = -1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >>> 1;
            if (index[mid].Offset <= offset)
            {
                found = mid;
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }

        return found < 0 ? 0 : index[found].Position;
    }

    private static void ReadSegment(Segment segment, long fromOffset, int maxCount, List<LogRecord> results)
    {
        using var fs = new FileStream(segment.Path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 16, FileOptions.SequentialScan);
        long pos = FindStartPosition(segment, fromOffset);
        fs.Seek(pos, SeekOrigin.Begin);

        var header = new byte[HeaderLength];
        while (pos < segment.Size && results.Count < maxCount)
        {
            fs.ReadExactly(header);
            var bodyLength = BinaryPrimitives.ReadInt32LittleEndian(header);
            var body = new byte[bodyLength];
            fs.ReadExactly(body);
            pos += HeaderLength + bodyLength;

            var record = Decode(body);
            if (record.Offset >= fromOffset)
            {
                results.Add(record);
            }
        }
    }

    private static LogRecord Decode(ReadOnlySpan<byte> body)
    {
        var offset = BinaryPrimitives.ReadInt64LittleEndian(body);
        var timestamp = BinaryPrimitives.ReadInt64LittleEndian(body[8..]);
        var keyLength = BinaryPrimitives.ReadInt32LittleEndian(body[16..]);
        var p = 20;

        string? key = null;
        if (keyLength >= 0)
        {
            key = Encoding.UTF8.GetString(body.Slice(p, keyLength));
            p += keyLength;
        }

        var topicLength = BinaryPrimitives.ReadUInt16LittleEndian(body[p..]);
        p += 2;
        var topic = Encoding.UTF8.GetString(body.Slice(p, topicLength));
        p += topicLength;

        var payload = body[p..].ToArray();
        return new LogRecord(offset, new MessageEnvelope(topic, payload, timestamp, key));
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    private sealed class Segment(long baseOffset, string path)
    {
        public long BaseOffset { get; } = baseOffset;

        public string Path { get; } = path;

        /// <summary>Bytes of valid, fully written frames.</summary>
        public long Size { get; set; }

        /// <summary>Offset of the next record that would be stored in this segment.</summary>
        public long NextOffset { get; set; } = baseOffset;

        /// <summary>Sparse index: (offset, file position) pairs, in ascending order.</summary>
        public List<(long Offset, long Position)> Index { get; } = [];

        public long LastIndexPosition { get; set; } = -1;
    }
}
