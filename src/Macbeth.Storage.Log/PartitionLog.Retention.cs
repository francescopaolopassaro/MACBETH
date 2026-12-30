using System.Globalization;

namespace Macbeth.Storage.Log;

/// <summary>
/// The logical start of a log: records below it are gone for every reader, whether or not their segment is still on disk.
/// Replicas of a cluster agree on it, which they could not on the files; whole segments below it are reclaimed later.
/// </summary>
public sealed partial class PartitionLog
{
    private long _startOffset;

    private string StartPath => Path.Combine(_directory, "start");

    /// <summary>First offset a reader can get.</summary>
    public long StartOffset
    {
        get { lock (_gate) { return _startOffset; } }
    }

    private void LoadStart() =>
        _startOffset = File.Exists(StartPath) && long.TryParse(File.ReadAllText(StartPath), NumberStyles.None, CultureInfo.InvariantCulture, out var start) ? start : 0;

    /// <summary>Sets where the log starts (it may go back, when the state of a snapshot is restored).</summary>
    public void SetStart(long offset)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        lock (_gate)
        {
            ThrowIfDisposed();
            if (offset == _startOffset) return;
            File.WriteAllText(StartPath + ".tmp", offset.ToString(CultureInfo.InvariantCulture));
            File.Move(StartPath + ".tmp", StartPath, overwrite: true);
            _startOffset = offset;
        }
    }

    /// <summary>
    /// Where the log would start to hold records no older than <paramref name="maxAge"/> and segments no larger than
    /// <paramref name="maxBytes"/> in all (by whole segments for the size). Null means no limit. Nothing changes.
    /// </summary>
    public long RetentionStart(long nowMs, TimeSpan? maxAge, long? maxBytes)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            var start = _startOffset;
            if (maxAge is { } age)
            {
                start = Math.Max(start, FindOffsetByTimestamp(nowMs - (long)age.TotalMilliseconds) ?? _nextOffset);
            }

            if (maxBytes is { } limit)
            {
                var total = _segments.Sum(s => s.Size);
                for (var i = 0; i < _segments.Count - 1 && total > limit; i++)
                {
                    total -= _segments[i].Size;
                    start = Math.Max(start, _segments[i + 1].BaseOffset);
                }
            }

            return start;
        }
    }

    /// <summary>Deletes the whole segments that hold nothing from <see cref="StartOffset"/> on. Returns how many.</summary>
    public int Reclaim()
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            var removed = 0;
            // A log whose every record is gone starts a new segment, so that the old one can go.
            if (_startOffset >= _nextOffset && _segments[^1].Size > 0) RollSegment(_nextOffset);
            while (_segments.Count > 1 && _segments[0].NextOffset <= _startOffset)
            {
                RemoveOldest();
                removed++;
            }

            return removed;
        }
    }

    /// <summary>Makes the next offset <paramref name="offset"/> when it is lower: a replica joining after records were trimmed.</summary>
    public void SkipTo(long offset)
    {
        lock (_gate)
        {
            ThrowIfDisposed();
            EnsureNextOffset(offset);
        }
    }
}
