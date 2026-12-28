using System.Buffers.Binary;
using System.Text;

namespace Macbeth.Storage.Log;

/// <summary>
/// Persistent index of one segment: the sparse offset index and the sparse time index.
/// It is written when a segment is sealed (and on dispose for the active one). On open it is trusted only when
/// it matches the segment file length exactly; otherwise the segment is scanned again and the index rebuilt.
/// Layout (little endian): "MBIX", version int32, file length int64, size int64, next offset int64, last timestamp int64,
/// index count int32, then (offset int64, position int64) pairs, time count int32, then (timestamp int64, offset int64) pairs.
/// </summary>
internal static class SegmentIndexFile
{
    private static readonly byte[] Magic = "MBIX"u8.ToArray();
    private const int Version = 1;

    public static string PathFor(string segmentPath) => Path.ChangeExtension(segmentPath, ".idx");

    public static void Save(string segmentPath, long fileLength, long size, long nextOffset, long lastTimestamp,
        IReadOnlyList<(long Offset, long Position)> index, IReadOnlyList<(long Timestamp, long Offset)> timeIndex)
    {
        var path = PathFor(segmentPath);
        var temp = path + ".tmp";
        var buffer = new byte[4 + 4 + 8 * 4 + 4 + index.Count * 16 + 4 + timeIndex.Count * 16];
        var p = 0;
        Magic.CopyTo(buffer, p); p += 4;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(p), Version); p += 4;
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), fileLength); p += 8;
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), size); p += 8;
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), nextOffset); p += 8;
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), lastTimestamp); p += 8;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(p), index.Count); p += 4;
        foreach (var (offset, position) in index)
        {
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), offset); p += 8;
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), position); p += 8;
        }

        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(p), timeIndex.Count); p += 4;
        foreach (var (timestamp, offset) in timeIndex)
        {
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), timestamp); p += 8;
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(p), offset); p += 8;
        }

        using (var fs = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            fs.Write(buffer, 0, p);
            fs.Flush(flushToDisk: true);
        }

        File.Move(temp, path, overwrite: true);
    }

    /// <summary>Loads the index when it is valid for the segment file as it is now. Returns false otherwise.</summary>
    public static bool TryLoad(string segmentPath, out Loaded loaded)
    {
        loaded = default;
        var path = PathFor(segmentPath);
        if (!File.Exists(path) || !File.Exists(segmentPath))
        {
            return false;
        }

        try
        {
            var data = File.ReadAllBytes(path);
            if (data.Length < 4 + 4 + 8 * 4 + 4 + 4 || !data.AsSpan(0, 4).SequenceEqual(Magic))
            {
                return false;
            }

            var p = 4;
            if (BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan(p)) != Version) return false;
            p += 4;
            var fileLength = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)); p += 8;
            if (fileLength != new FileInfo(segmentPath).Length) return false;

            var size = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)); p += 8;
            var nextOffset = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)); p += 8;
            var lastTimestamp = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)); p += 8;

            var count = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan(p)); p += 4;
            if (count < 0 || data.Length < p + count * 16 + 4) return false;
            var index = new List<(long Offset, long Position)>(count);
            for (var i = 0; i < count; i++)
            {
                index.Add((BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)), BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p + 8))));
                p += 16;
            }

            var timeCount = BinaryPrimitives.ReadInt32LittleEndian(data.AsSpan(p)); p += 4;
            if (timeCount < 0 || data.Length != p + timeCount * 16) return false;
            var time = new List<(long Timestamp, long Offset)>(timeCount);
            for (var i = 0; i < timeCount; i++)
            {
                time.Add((BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p)), BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(p + 8))));
                p += 16;
            }

            loaded = new Loaded(size, nextOffset, lastTimestamp, index, time);
            return true;
        }
        catch (IOException)
        {
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
    }

    public readonly record struct Loaded(
        long Size,
        long NextOffset,
        long LastTimestamp,
        List<(long Offset, long Position)> Index,
        List<(long Timestamp, long Offset)> TimeIndex);
}
