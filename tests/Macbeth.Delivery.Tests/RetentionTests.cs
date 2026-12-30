using System.Text;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery.Tests;

public sealed class RetentionTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-retention", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static long DaysAgo(int days) => DateTimeOffset.UtcNow.AddDays(-days).ToUnixTimeMilliseconds();

    private static MessageEnvelope Message(string text, long at) => new("t/x", Encoding.UTF8.GetBytes(text), at);

    private static string[] Texts(IEnumerable<LogRecord> records) => [.. records.Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span))];

    [Fact]
    public void Records_older_than_the_limit_are_gone_even_from_queues_and_partitions_and_segments_roll_by_age()
    {
        var options = new BrokerOptions
        {
            RetentionMaxAge = TimeSpan.FromDays(7),
            LogOptions = new PartitionLogOptions { SegmentMaxAge = TimeSpan.FromDays(1) },
        };
        using (var broker = new MacbethBroker(_root, options))
        {
            var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")]);
            var orders = broker.CreatePartitionedTopic("orders", 1);
            broker.Publish(Message("ten days", DaysAgo(10)));
            broker.Publish(Message("nine days", DaysAgo(9)));
            broker.Publish(Message("today", DaysAgo(0)));
            orders.Publish(new MessageEnvelope("orders", "old"u8.ToArray(), DaysAgo(30)));
            var lease = Assert.Single(queue.Dequeue(1));
            Assert.Equal(1, orders.Lag("g"));

            // Days older than the roll age are in segments of their own, so they can leave the disk.
            Assert.True(Directory.GetFiles(Path.Combine(_root, "log"), "*.log").Length >= 3);
            Assert.True(broker.ApplyRetention() >= 2);

            Assert.Equal(["today"], Texts(broker.Log.Read(0, 10)));
            Assert.Equal(2, broker.Log.EarliestOffset);
            Assert.False(queue.Ack(lease.Token)); // the leased message is gone with its lease
            Assert.Equal("today", Encoding.UTF8.GetString(Assert.Single(queue.Dequeue(10)).Message.Payload.Span));
            Assert.Equal(0, orders.Lag("g"));
            Assert.Empty(orders.Read(0, 0, 10));
            Assert.Equal(1, orders.Publish(new MessageEnvelope("orders", "new"u8.ToArray(), DaysAgo(0))).Offset); // offsets go on
        }

        using var again = new MacbethBroker(_root, options);
        Assert.Equal(["today"], Texts(again.Log.Read(0, 10)));
        Assert.Equal(1, again.GetPartitionedTopic("orders")!.NextOffset(0) - 1);
    }

    [Fact]
    public void A_snapshot_of_trimmed_logs_brings_an_empty_node_to_the_same_offsets()
    {
        var options = new BrokerOptions { RetentionMaxAge = TimeSpan.FromDays(7), LogOptions = new PartitionLogOptions { SegmentMaxAge = TimeSpan.FromDays(1) } };
        using var from = new MacbethBroker(Path.Combine(_root, "from"), options);
        var orders = from.CreatePartitionedTopic("orders", 2);
        from.Publish(Message("old", DaysAgo(10)));
        from.Publish(Message("today", DaysAgo(0)));
        // Everything in this partition is too old: only the numbering is left of it.
        orders.Log(0).Append(new MessageEnvelope("orders", "old"u8.ToArray(), DaysAgo(30)));
        from.ApplyRetention();
        var lines = from.ExportState();
        var meta = new SnapshotMeta(10, 1, from.Log.NextOffset);

        using var to = new MacbethBroker(Path.Combine(_root, "to"), options);
        var install = new MacbethBroker.SnapshotInstall(to, meta.Index);
        var have = string.Empty;
        for (var i = 0; ; i++)
        {
            Assert.True(i < 20, "never completed");
            var (at, done, chunk) = from.Chunk(meta, lines, have);
            install.Take(meta.Index, at, chunk);
            if (install.Complete(done, at, chunk.Count)) break;
            have = install.Have();
        }

        to.LoadState(install.Lines);
        Assert.Equal(lines, to.ExportState());
        Assert.Equal(["today"], Texts(to.Log.Read(0, 10)));
        Assert.Equal((2L, 1L), (to.Log.NextOffset, to.GetPartitionedTopic("orders")!.NextOffset(0)));
    }
}
