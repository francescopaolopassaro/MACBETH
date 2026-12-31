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
public sealed partial class PartitionLog : IDisposable
{
    private const int HeaderLength = 8;
    private const int MinBodyLength = 8 + 8 + 4 + 2;

    private readonly string _directory;
    private readonly PartitionLogOptions _options;
    private readonly List<Segment> _segments = [];
    private readonly object _gate = new();
    private readonly object _syncGate = new();
    private long _durableOffset; // every record below this offset is on disk
    // A handle of its own for flushing: Windows serialises the operations of one open file.
    private Microsoft.Win32.SafeHandles.SafeFileHandle? _flushHandle;
    private FileStream? _active;
    private long _nextOffset;
    private bool _disposed;
    private bool _faulted;

    public PartitionLog(string directory, PartitionLogOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        _directory = directory;
        _options = options ?? new PartitionLogOptions();
        Directory.CreateDirectory(directory);
        Recover();
        LoadStart();
    }

    /// <summary>Offset that the next appended record will receive.</summary>
    public long NextOffset
    {
        get { lock (_gate) { return _nextOffset; } }
    }

    /// <summary>Lowest offset a reader can get: retention raises it.</summary>
    public long EarliestOffset
    {
        get { lock (_gate) { return Math.Max(_startOffset, _segments.Count == 0 ? 0 : _segments[0].BaseOffset); } }
    }

    /// <summary>Appends an envelope and returns the offset assigned to it.</summary>
    /// <remarks>With <see cref="PartitionLogOptions.FlushOnAppend"/> it returns once the record is on disk.</remarks>
    public long Append(MessageEnvelope envelope) => AppendInternal(envelope, preservedOffset: null);

    /// <summary>
    /// Appends without waiting for the disk. Call <see cref="WaitDurable"/> before acknowledging it: a caller that
    /// serialises appends with its own lock releases it in between, so that one disk flush covers many messages.
    /// </summary>
    public long AppendBuffered(MessageEnvelope envelope) => AppendInternal(envelope, preservedOffset: null, wait: false);

    /// <summary>
    /// Returns when the record at <paramref name="offset"/> is on disk (group commit: whoever flushes does it for all
    /// the records written so far). Does nothing when <see cref="PartitionLogOptions.FlushOnAppend"/> is off.
    /// </summary>
    public void WaitDurable(long offset)
    {
        if (!_options.FlushOnAppend)
        {
            return;
        }

        lock (_syncGate)
        {
            while (Volatile.Read(ref _durableOffset) <= offset)
            {
                Microsoft.Win32.SafeHandles.SafeFileHandle handle;
                long end;
                lock (_gate)
                {
                    ThrowIfDisposed();
                    handle = _flushHandle ??= File.OpenHandle(_active!.Name, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
                    end = _nextOffset;
                }

                try
                {
                    RandomAccess.FlushToDisk(handle);
                }
                catch (ObjectDisposedException)
                {
                    continue; // the segment was closed meanwhile, and it is flushed before closing
                }

                MarkDurable(end);
            }
        }
    }

    private void MarkDurable(long offset)
    {
        long seen;
        while ((seen = Volatile.Read(ref _durableOffset)) < offset && Interlocked.CompareExchange(ref _durableOffset, offset, seen) != seen)
        {
        }
    }

    /// <summary>Flushes and closes the active segment.</summary>
    private void CloseActive()
    {
        _flushHandle?.Dispose();
        _flushHandle = null;
        if (_active is null)
        {
            return;
        }

        if (_options.FlushOnAppend)
        {
            _active.Flush(flushToDisk: true);
            MarkDurable(_nextOffset);
        }

        _active.Dispose();
        _active = null;
    }

    /// <summary>
    /// Stops readers and other writers until disposed (on the same thread), so that several appends become visible
    /// together. Use <see cref="AppendBuffered"/> and <see cref="FlushHeld"/> while holding it, not <see cref="WaitDurable"/>.
    /// </summary>
    public IDisposable Hold()
    {
        Monitor.Enter(_gate);
        return new Held(_gate);
    }

    /// <summary>Forces the appended records to the disk. The caller holds the log (<see cref="Hold"/>).</summary>
    public void FlushHeld()
    {
        if (!Monitor.IsEntered(_gate))
        {
            throw new InvalidOperationException("The log is not held.");
        }

        if (_options.FlushOnAppend)
        {
            _active!.Flush(flushToDisk: true);
            MarkDurable(_nextOffset);
        }
    }

    /// <summary>Refuses every further append until the log is opened again (a change was left half done).</summary>
    public void Fault()
    {
        lock (_gate)
        {
            _faulted = true;
        }
    }

    /// <summary>Throws when <see cref="Append"/> would refuse the envelope.</summary>
    public void Validate(MessageEnvelope envelope)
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
        if (MinBodyLength + PropertiesLength(envelope) + keyBytes + topicBytes + envelope.Payload.Length > _options.MaxRecordBodyBytes)
        {
            throw new ArgumentException("Record exceeds MaxRecordBodyBytes.", nameof(envelope));
        }
    }

    private sealed class Held(object gate) : IDisposable
    {
        public void Dispose() => Monitor.Exit(gate);
    }

    /// <summary>Appends with an explicit offset (used by compaction). The offset must not be below <see cref="NextOffset"/>.</summary>
    private long AppendInternal(MessageEnvelope envelope, long? preservedOffset, bool wait = true)
    {
        var appended = Write(envelope, preservedOffset);
        if (wait)
        {
            WaitDurable(appended);
        }

        return appended;
    }

    private long Write(MessageEnvelope envelope, long? preservedOffset)
    {
        Validate(envelope);
        var topicBytes = Encoding.UTF8.GetByteCount(envelope.Topic);
        var keyBytes = envelope.Key is null ? 0 : Encoding.UTF8.GetByteCount(envelope.Key);
        var bodyLength = MinBodyLength + PropertiesLength(envelope) + keyBytes + topicBytes + envelope.Payload.Length;
        var frameLength = HeaderLength + bodyLength;

        lock (_gate)
        {
            ThrowIfDisposed();
            if (_faulted)
            {
                throw new IOException("The log refuses appends after a failed transaction: restart to complete it.");
            }

            if (preservedOffset is long po && po < _nextOffset)
            {
                throw new ArgumentOutOfRangeException(nameof(preservedOffset), "Preserved offset is below the next offset.");
            }

            var active = _segments[^1];
            var offset = preservedOffset ?? _nextOffset;
            var old = _options.SegmentMaxAge is { } segmentAge && active.TimeIndex.Count > 0
                && envelope.TimestampMs - active.TimeIndex[0].Timestamp >= (long)segmentAge.TotalMilliseconds;
            if (active.Size > 0 && (old || active.Size + frameLength > _options.SegmentMaxBytes))
            {
                RollSegment(offset);
                active = _segments[^1];
            }

            var frame = ArrayPool<byte>.Shared.Rent(frameLength);
            try
            {
                var body = frame.AsSpan(HeaderLength, bodyLength);
                var p = 0;
                BinaryPrimitives.WriteInt64LittleEndian(body[p..], offset);
                p += 8;
                BinaryPrimitives.WriteInt64LittleEndian(body[p..], envelope.TimestampMs);
                p += 8;
                if (!envelope.Properties.IsEmpty)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(body[p..], HasProperties);
                    BinaryPrimitives.WriteInt32LittleEndian(body[(p + 4)..], envelope.Properties.Length);
                    envelope.Properties.Span.CopyTo(body[(p + 8)..]);
                    p += 8 + envelope.Properties.Length;
                }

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
                _active.Flush(flushToDisk: false); // to the operating system; the disk is waited for outside the lock
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(frame);
            }

            if (active.Index.Count == 0 || active.Size - active.LastIndexPosition >= _options.IndexIntervalBytes)
            {
                active.Index.Add((offset, active.Size));
                active.TimeIndex.Add((envelope.TimestampMs, offset));
                active.LastIndexPosition = active.Size;
            }

            active.LastTimestamp = envelope.TimestampMs;

            active.Size += frameLength;
            active.NextOffset = offset + 1;
            _nextOffset = Math.Max(_nextOffset, offset + 1);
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
        lock (_gate)
        {
            return ReadStored(Math.Max(fromOffset, _startOffset), maxCount);
        }
    }

    /// <summary>
    /// Like <see cref="Read"/>, but also gives records below <see cref="StartOffset"/> that are still on disk (a replica
    /// catching up from a snapshot taken before the last trim needs them).
    /// </summary>
    public List<LogRecord> ReadStored(long fromOffset, int maxCount)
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

    /// <summary>Drops every record from <paramref name="offset"/> on (what a replica appended after its last snapshot).</summary>
    public void TruncateTo(long offset)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            if (offset >= _nextOffset)
            {
                if (offset > _nextOffset) throw new InvalidDataException("The log ends before that offset.");
                return;
            }

            CloseActive();
            // Whole segments from that offset on go; one stays, so that the numbering goes on.
            var keep = _segments.Count - 1;
            while (keep > 0 && _segments[keep].BaseOffset > offset) keep--;
            foreach (var later in _segments.Skip(keep + 1))
            {
                File.Delete(later.Path);
                File.Delete(SegmentIndexFile.PathFor(later.Path));
            }

            var path = _segments[keep].Path;
            using (var fs = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite))
            {
                var header = new byte[HeaderLength + 8]; // length, checksum, offset
                long position = 0;
                while (position + header.Length <= fs.Length)
                {
                    fs.Position = position;
                    fs.ReadExactly(header);
                    if (BinaryPrimitives.ReadInt64LittleEndian(header.AsSpan(HeaderLength)) >= offset) break;
                    position += HeaderLength + BinaryPrimitives.ReadInt32LittleEndian(header);
                }

                fs.SetLength(position);
                fs.Flush(flushToDisk: true);
            }

            File.Delete(SegmentIndexFile.PathFor(path));
            _segments.Clear();
            Recover();
            lock (_syncGate) _durableOffset = Math.Min(_durableOffset, offset);
        }
    }

    /// <summary>Forces to disk every segment that holds records from <paramref name="offset"/> on.</summary>
    public void SyncFrom(long offset)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            foreach (var segment in _segments.Where(s => s.NextOffset > offset))
            {
                using var handle = File.OpenHandle(segment.Path, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
                RandomAccess.FlushToDisk(handle);
            }
        }
    }

    /// <summary>
    /// Returns the first offset whose timestamp is &gt;= <paramref name="timestampMs"/>, assuming timestamps
    /// grow with offsets. Segments are skipped by their last timestamp, and inside a segment the sparse time index
    /// is searched by binary search, so only a short range is read.
    /// </summary>
    public long? FindOffsetByTimestamp(long timestampMs)
    {
        lock (_gate)
        {
            foreach (var segment in _segments)
            {
                if (segment.LastTimestamp < 0 || segment.LastTimestamp < timestampMs)
                {
                    continue;
                }

                var start = segment.BaseOffset;
                var time = segment.TimeIndex;
                var lo = 0;
                var hi = time.Count - 1;
                var found = -1;
                while (lo <= hi)
                {
                    var mid = lo + (hi - lo) / 2;
                    if (time[mid].Timestamp < timestampMs)
                    {
                        found = mid;
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid - 1;
                    }
                }

                if (found >= 0)
                {
                    start = time[found].Offset;
                }

                var offset = start;
                while (true)
                {
                    var batch = Read(offset, 1024);
                    if (batch.Count == 0)
                    {
                        break;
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

            return null;
        }
    }

    /// <summary>The size of the segment files.</summary>
    public long TotalBytes
    {
        get
        {
            lock (_gate) return _segments.Sum(s => (long)s.Size);
        }
    }

    /// <summary>
    /// Log compaction by key: keeps only the latest record per key, removes keys whose latest record is a
    /// tombstone (empty payload), and keeps every record without a key. Offsets are preserved.
    /// The new log is built in a sibling directory and swapped in; a crash leaves <c>.compacting</c> or
    /// <c>.old</c> siblings that must be inspected manually before the original is removed.
    /// </summary>
    public void Compact() => Compact(long.MaxValue);

    /// <summary>As <see cref="Compact()"/>, keeping every record from <paramref name="keepFrom"/> on.</summary>
    public void Compact(long keepFrom)
    {
        lock (_gate)
        {
            ThrowIfDisposed();

            // First pass: the latest offset of each key of each topic (only they are kept in memory, not payloads).
            var latest = new Dictionary<(string Topic, string Key), long>();
            for (long from = 0; ;)
            {
                var batch = Read(from, 4096);
                if (batch.Count == 0) break;
                foreach (var record in batch)
                {
                    if (record.Envelope.Key is { } key)
                    {
                        latest[(record.Envelope.Topic, key)] = record.Offset;
                    }
                }

                from = batch[^1].Offset + 1;
            }

            // Second pass: copy the survivors in batches.
            IEnumerable<LogRecord> Survivors()
            {
                for (long from = 0; ;)
                {
                    var batch = Read(from, 4096);
                    if (batch.Count == 0) yield break;
                    foreach (var r in batch)
                    {
                        if (r.Offset >= keepFrom || r.Envelope.Key is null
                            || (latest[(r.Envelope.Topic, r.Envelope.Key)] == r.Offset && r.Envelope.Payload.Length > 0))
                        {
                            yield return r;
                        }
                    }

                    from = batch[^1].Offset + 1;
                }
            }
            var survivors = Survivors();

            var tempDirectory = _directory + ".compacting";
            if (Directory.Exists(tempDirectory))
            {
                Directory.Delete(tempDirectory, recursive: true);
            }

            var nextOffset = _nextOffset;
            // The temporary log must keep every survivor, so retention is switched off for it.
            var tempOptions = new PartitionLogOptions
            {
                SegmentMaxBytes = _options.SegmentMaxBytes,
                SegmentMaxAge = _options.SegmentMaxAge,
                IndexIntervalBytes = _options.IndexIntervalBytes,
                MaxRecordBodyBytes = _options.MaxRecordBodyBytes,
                FlushOnAppend = _options.FlushOnAppend,
            };
            using (var temp = new PartitionLog(tempDirectory, tempOptions))
            {
                foreach (var record in survivors)
                {
                    temp.AppendInternal(record.Envelope, record.Offset);
                }

                temp.EnsureNextOffset(nextOffset);
                temp.SetStart(_startOffset);
            }

            CloseActive();
            _segments.Clear();

            var oldDirectory = _directory + ".old";
            if (Directory.Exists(oldDirectory))
            {
                Directory.Delete(oldDirectory, recursive: true);
            }

            Directory.Move(_directory, oldDirectory);
            Directory.Move(tempDirectory, _directory);
            Directory.Delete(oldDirectory, recursive: true);

            Recover();
        }
    }

    /// <summary>
    /// Retention by size: deletes the oldest whole segments while the total size exceeds
    /// <paramref name="maxTotalBytes"/>. The active segment is never deleted. Returns the number of segments removed.
    /// </summary>
    public int ApplyRetention(long maxTotalBytes)
    {
        lock (_gate)
        {
            ThrowIfDisposed();

            var removed = 0;
            while (_segments.Count > 1 && _segments.Sum(s => s.Size) > maxTotalBytes)
            {
                RemoveOldest();
                removed++;
            }

            return removed;
        }
    }

    /// <summary>
    /// Retention by age: deletes the oldest whole segments whose last record is older than <paramref name="maxAge"/>
    /// at <paramref name="nowMs"/>. The active segment is never deleted. Returns the number of segments removed.
    /// </summary>
    public int ApplyRetentionByAge(long nowMs, TimeSpan maxAge)
    {
        lock (_gate)
        {
            ThrowIfDisposed();

            var removed = 0;
            var cutoff = nowMs - (long)maxAge.TotalMilliseconds;
            while (_segments.Count > 1 && _segments[0].LastTimestamp >= 0 && _segments[0].LastTimestamp < cutoff)
            {
                RemoveOldest();
                removed++;
            }

            return removed;
        }
    }

    /// <summary>Deletes the oldest segment and its index file. Never called on the active segment.</summary>
    private void RemoveOldest()
    {
        var oldest = _segments[0];
        _segments.RemoveAt(0);
        File.Delete(oldest.Path);
        var index = SegmentIndexFile.PathFor(oldest.Path);
        if (File.Exists(index))
        {
            File.Delete(index);
        }
    }

    private void ApplyConfiguredRetention()
    {
        if (_options.RetentionMaxBytes is { } maxBytes)
        {
            ApplyRetention(maxBytes);
        }

        if (_options.RetentionMaxAge is { } maxAge)
        {
            ApplyRetentionByAge(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), maxAge);
        }
    }

    private void EnsureNextOffset(long nextOffset)
    {
        if (nextOffset > _nextOffset)
        {
            RollSegment(nextOffset);
            _nextOffset = nextOffset;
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
            CloseActive();
            if (_segments.Count > 0)
            {
                PersistIndex(_segments[^1]);
            }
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
            var truncated = false;
            if (SegmentIndexFile.TryLoad(files[i], out var loaded))
            {
                segment.Size = loaded.Size;
                segment.NextOffset = loaded.NextOffset;
                segment.LastTimestamp = loaded.LastTimestamp;
                segment.Index.AddRange(loaded.Index);
                segment.TimeIndex.AddRange(loaded.TimeIndex);
                segment.LastIndexPosition = loaded.Index.Count > 0 ? loaded.Index[^1].Position : -1;
            }
            else
            {
                truncated = Scan(segment);
            }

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

                // Offsets must be strictly increasing; gaps are allowed (left behind by compaction).
                if (record.Offset < expected)
                {
                    break;
                }

                if (segment.Index.Count == 0 || pos - segment.LastIndexPosition >= _options.IndexIntervalBytes)
                {
                    segment.Index.Add((record.Offset, pos));
                    segment.TimeIndex.Add((record.Envelope.TimestampMs, record.Offset));
                    segment.LastIndexPosition = pos;
                }

                segment.LastTimestamp = record.Envelope.TimestampMs;

                pos += HeaderLength + bodyLength;
                expected = record.Offset + 1;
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
        CloseActive();
        if (_segments.Count > 0)
        {
            PersistIndex(_segments[^1]);
        }

        var segment = new Segment(baseOffset, Path.Combine(_directory, $"{baseOffset:D20}.log"));
        _segments.Add(segment);
        OpenActive(segment);
        ApplyConfiguredRetention();
    }

    private static void PersistIndex(Segment segment)
    {
        try
        {
            var length = new FileInfo(segment.Path).Length;
            SegmentIndexFile.Save(segment.Path, length, segment.Size, segment.NextOffset, segment.LastTimestamp, segment.Index, segment.TimeIndex);
        }
        catch (IOException)
        {
            // The index is an optimisation: without it the segment is simply scanned again on open.
        }
    }

    private void OpenActive(Segment segment)
    {
        CloseActive();
        _active = new FileStream(segment.Path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite, 1 << 16);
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

    // In place of the key length: the MQTT 5 properties come first, then the key. Records without them are as before.
    private const int HasProperties = -2;

    private static int PropertiesLength(MessageEnvelope envelope) => envelope.Properties.IsEmpty ? 0 : 8 + envelope.Properties.Length;

    private static LogRecord Decode(ReadOnlySpan<byte> body)
    {
        var offset = BinaryPrimitives.ReadInt64LittleEndian(body);
        var timestamp = BinaryPrimitives.ReadInt64LittleEndian(body[8..]);
        var keyLength = BinaryPrimitives.ReadInt32LittleEndian(body[16..]);
        var p = 20;
        byte[]? properties = null;
        if (keyLength == HasProperties)
        {
            var length = BinaryPrimitives.ReadInt32LittleEndian(body[p..]);
            p += 4;
            properties = body.Slice(p, length).ToArray();
            p += length;
            keyLength = BinaryPrimitives.ReadInt32LittleEndian(body[p..]);
            p += 4;
        }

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
        return new LogRecord(offset, new MessageEnvelope(topic, payload, timestamp, key) { Properties = properties });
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

        /// <summary>Sparse time index: (timestamp, offset) pairs, in ascending order, at the same points as <see cref="Index"/>.</summary>
        public List<(long Timestamp, long Offset)> TimeIndex { get; } = [];

        /// <summary>Timestamp of the last record in this segment, or -1 when it is empty.</summary>
        public long LastTimestamp { get; set; } = -1;
    }
}
