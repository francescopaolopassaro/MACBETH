using System.Text;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Storage.Tests;

public sealed class PartitionLogTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public void Crc32C_matches_standard_check_value()
    {
        var value = Encoding.ASCII.GetBytes("123456789");
        Assert.Equal(0xE3069283u, Crc32C.HashToUInt32(value));
    }

    [Fact]
    public void Append_then_read_returns_records_in_order_with_offsets()
    {
        using var log = new PartitionLog(_root);

        var first = log.Append(Envelope("sensors/a", "one", key: "k1"));
        var second = log.Append(Envelope("sensors/b", "two", key: null));

        Assert.Equal(0, first);
        Assert.Equal(1, second);
        Assert.Equal(2, log.NextOffset);

        var records = log.Read(0, 10);
        Assert.Equal(2, records.Count);
        Assert.Equal("sensors/a", records[0].Envelope.Topic);
        Assert.Equal("k1", records[0].Envelope.Key);
        Assert.Equal("two", Encoding.UTF8.GetString(records[1].Envelope.Payload.Span));
        Assert.Null(records[1].Envelope.Key);
    }

    [Fact]
    public void Records_survive_reopen()
    {
        using (var log = new PartitionLog(_root))
        {
            log.Append(Envelope("a/b", "persisted"));
        }

        using var reopened = new PartitionLog(_root);
        Assert.Equal(1, reopened.NextOffset);
        Assert.Equal("persisted", Encoding.UTF8.GetString(reopened.Read(0, 1)[0].Envelope.Payload.Span));
    }

    [Fact]
    public void Torn_tail_is_truncated_on_recovery()
    {
        using (var log = new PartitionLog(_root))
        {
            log.Append(Envelope("a/b", "one"));
            log.Append(Envelope("a/b", "two"));
        }

        // Simulate a crash in the middle of a write: a partial frame at the end of the active segment.
        var segment = Directory.GetFiles(_root, "*.log").Single();
        using (var fs = new FileStream(segment, FileMode.Append, FileAccess.Write))
        {
            fs.Write([0x40, 0x00, 0x00, 0x00, 0x12, 0x34]);
        }

        using var recovered = new PartitionLog(_root);
        Assert.Equal(2, recovered.NextOffset);
        Assert.Equal(2, recovered.Read(0, 10).Count);

        var next = recovered.Append(Envelope("a/b", "three"));
        Assert.Equal(2, next);
    }

    [Fact]
    public void Segments_roll_and_reads_span_them()
    {
        var options = new PartitionLogOptions { SegmentMaxBytes = 256, FlushOnAppend = false };
        using var log = new PartitionLog(_root, options);

        for (var i = 0; i < 50; i++)
        {
            log.Append(Envelope("s/t", $"payload-{i:D3}"));
        }

        Assert.True(Directory.GetFiles(_root, "*.log").Length > 1);

        var all = log.Read(0, 100);
        Assert.Equal(50, all.Count);
        Assert.Equal(49, all[^1].Offset);

        var tail = log.Read(40, 100);
        Assert.Equal(10, tail.Count);
        Assert.Equal(40, tail[0].Offset);
    }

    [Fact]
    public void FindOffsetByTimestamp_returns_first_offset_at_or_after_time()
    {
        using var log = new PartitionLog(_root);
        log.Append(new MessageEnvelope("t/x", Array.Empty<byte>(), 1000));
        log.Append(new MessageEnvelope("t/x", Array.Empty<byte>(), 2000));
        log.Append(new MessageEnvelope("t/x", Array.Empty<byte>(), 3000));

        Assert.Equal(1, log.FindOffsetByTimestamp(1500));
        Assert.Null(log.FindOffsetByTimestamp(9999));
    }

    [Fact]
    public void Append_rejects_wildcard_topics()
    {
        using var log = new PartitionLog(_root);
        Assert.Throws<ArgumentException>(() => log.Append(Envelope("sensors/+", "x")));
    }

    private static MessageEnvelope Envelope(string topic, string payload, string? key = null) =>
        new(topic, Encoding.UTF8.GetBytes(payload), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), key);

    private static MessageEnvelope At(long ts, string text) => new("sensors/t", Encoding.UTF8.GetBytes(text), ts);

    [Fact]
    public void Time_lookup_across_segments_matches_a_linear_scan()
    {
        var dir = Path.Combine(_root, "time");
        var options = new PartitionLogOptions { SegmentMaxBytes = 512, IndexIntervalBytes = 64, FlushOnAppend = false };
        using (var log = new PartitionLog(dir, options))
        {
            for (var i = 0; i < 400; i++) log.Append(At(1_000 + i * 10, $"m{i}"));
        }

        using var reopened = new PartitionLog(dir, options);
        Assert.Equal(0, reopened.FindOffsetByTimestamp(0));
        Assert.Equal(0, reopened.FindOffsetByTimestamp(1_000));
        Assert.Equal(50, reopened.FindOffsetByTimestamp(1_495));
        Assert.Equal(399, reopened.FindOffsetByTimestamp(1_000 + 399 * 10));
        Assert.Null(reopened.FindOffsetByTimestamp(1_000 + 400 * 10));
    }

    [Fact]
    public void Persisted_index_is_rebuilt_when_missing_or_corrupt()
    {
        var dir = Path.Combine(_root, "rebuild");
        var options = new PartitionLogOptions { SegmentMaxBytes = 512, IndexIntervalBytes = 64, FlushOnAppend = false };
        using (var log = new PartitionLog(dir, options))
        {
            for (var i = 0; i < 100; i++) log.Append(At(5_000 + i, $"r{i}"));
        }

        var indexFiles = Directory.GetFiles(dir, "*.idx");
        Assert.NotEmpty(indexFiles);

        // Corrupt one index and delete another: both must be ignored and rebuilt from the log.
        File.WriteAllBytes(indexFiles[0], [1, 2, 3, 4, 5]);
        if (indexFiles.Length > 1) File.Delete(indexFiles[1]);

        using var reopened = new PartitionLog(dir, options);
        Assert.Equal(100, reopened.NextOffset);
        Assert.Equal(42, reopened.FindOffsetByTimestamp(5_042));
        var all = reopened.Read(0, 1000);
        Assert.Equal(100, all.Count);
        Assert.Equal("r99", Encoding.UTF8.GetString(all[99].Envelope.Payload.Span));
    }

    [Fact]
    public void Persisted_index_is_not_trusted_after_the_segment_file_changes()
    {
        var dir = Path.Combine(_root, "changed");
        var options = new PartitionLogOptions { SegmentMaxBytes = 1_000_000, IndexIntervalBytes = 64, FlushOnAppend = false };
        using (var log = new PartitionLog(dir, options))
        {
            for (var i = 0; i < 20; i++) log.Append(At(100 + i, $"c{i}"));
        }

        // Append a torn half-frame to the only segment, as a crash mid-write would leave it.
        var segment = Directory.GetFiles(dir, "*.log").Single();
        using (var fs = new FileStream(segment, FileMode.Append, FileAccess.Write))
        {
            fs.Write([9, 0, 0, 0, 1, 2, 3]);
        }

        using var reopened = new PartitionLog(dir, options);
        Assert.Equal(20, reopened.NextOffset);
        Assert.Equal(20, reopened.Read(0, 1000).Count);
    }
}
