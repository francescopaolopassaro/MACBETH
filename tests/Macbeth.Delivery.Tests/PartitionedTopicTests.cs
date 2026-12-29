using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

/// <summary>The same scenarios as the Rust tests in <c>macbeth-log/src/partitioned.rs</c>.</summary>
public sealed class PartitionedTopicTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-part", Guid.NewGuid().ToString("N"));
    private long _now;

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static MessageEnvelope Keyed(string key, string value) => new("orders", Encoding.UTF8.GetBytes(value), 1, key);

    private PartitionedTopic Create(int partitions) => PartitionedTopic.Create(_root, partitions, clockMs: () => _now);

    [Fact]
    public void Hash_and_names_match_the_rust_vectors()
    {
        Assert.Equal(0x811c9dc5u, PartitionedTopic.KeyHash(""));
        Assert.Equal(0xe40c292cu, PartitionedTopic.KeyHash("a"));
        Assert.Equal(0xbf9cf968u, PartitionedTopic.KeyHash("foobar"));
        foreach (var bad in new[] { "", "Orders", "a/b", "..", "a.", ".a", "c:", "a\n" })
        {
            Assert.False(PartitionedTopic.IsValidName(bad), bad);
        }

        Assert.True(PartitionedTopic.IsValidName("orders.v1-eu_2"));
    }

    [Fact]
    public void A_key_stays_on_one_partition_in_order()
    {
        using var topic = Create(4);
        for (var i = 0; i < 20; i++) topic.Publish(Keyed("device-7", i.ToString()));

        var values = topic.Read(topic.PartitionOf("device-7"), 0, 100).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span));
        Assert.Equal(Enumerable.Range(0, 20).Select(i => i.ToString()), values);
        Assert.Throws<ArgumentException>(() => PartitionedTopic.Create(_root, 5));
    }

    [Fact]
    public void Members_share_partitions_and_old_generations_are_refused()
    {
        long committed;
        using (var topic = Create(4))
        {
            for (var i = 0; i < 40; i++) topic.Publish(Keyed($"k{i}", "v"));

            var second = TimeSpan.FromSeconds(1);
            var first = topic.Join("billing", "a", second);
            Assert.Equal([0, 1, 2, 3], first.Partitions);
            _now = 1;
            var b = topic.Join("billing", "b", second);
            Assert.Equal([2, 3], b.Partitions); // a keeps what it can
            Assert.Throws<GroupRebalanceException>(() => topic.Poll("billing", "a", first.Generation, 100));
            var a = topic.Heartbeat("billing", "a");
            Assert.Equal([0, 1], a.Partitions);
            Assert.All(topic.Poll("billing", "a", a.Generation, 100), m => Assert.Contains(m.Partition, a.Partitions));
            Assert.Throws<PartitionNotAssignedException>(() => topic.Commit("billing", "a", a.Generation, 2, 1));
            foreach (var p in a.Partitions) topic.Commit("billing", "a", a.Generation, p, topic.NextOffset(p));

            // b stops sending heartbeats: a gets its partitions.
            _now = 900;
            topic.Heartbeat("billing", "a");
            _now = 1500;
            Assert.Equal([0, 1, 2, 3], topic.Heartbeat("billing", "a").Partitions);
            Assert.Throws<GroupRebalanceException>(() => topic.Commit("billing", "b", b.Generation, 2, 1));
            committed = topic.NextOffset(0) + topic.NextOffset(1);
        }

        using var reopened = PartitionedTopic.Open(_root);
        Assert.Equal(40 - committed, reopened.Lag("billing"));
    }

    [Fact]
    public void A_retried_sequence_is_not_appended_twice_also_after_a_restart()
    {
        PublishedMessage stored;
        using (var topic = Create(2))
        {
            stored = topic.Publish(Keyed("k", "1"), "p1", 1);
            Assert.False(stored.Duplicate);
            Assert.Equal(stored with { Duplicate = true }, topic.Publish(Keyed("k", "1"), "p1", 1));
        }

        // A line whose record never reached the log must not hide the retry.
        File.AppendAllText(Path.Combine(_root, "producers.journal"), $"S p1 2 {stored.Partition} {stored.Offset + 1}\n");
        using var reopened = PartitionedTopic.Open(_root);
        Assert.Equal(stored with { Duplicate = true }, reopened.Publish(Keyed("k", "1"), "p1", 1));
        Assert.Equal(new PublishedMessage(stored.Partition, stored.Offset + 1, false), reopened.Publish(Keyed("k", "2"), "p1", 2));
        Assert.Equal(2, reopened.Read(stored.Partition, 0, 10).Count);
    }

    [Fact]
    public void Broker_keeps_partitioned_topics_across_restarts()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.CreatePartitionedTopic("orders", 3).Publish(Keyed("k", "v"));
            Assert.Throws<ArgumentException>(() => broker.CreatePartitionedTopic("../up", 1));
        }

        using var again = new MacbethBroker(_root);
        Assert.Equal(["orders"], again.ListPartitionedTopics());
        var topic = again.GetPartitionedTopic("orders")!;
        Assert.Equal(3, topic.PartitionCount);
        Assert.Single(topic.Read(topic.PartitionOf("k"), 0, 10));
        Assert.Null(again.GetPartitionedTopic("missing"));
    }

    [Fact]
    public void A_stream_group_name_with_a_newline_is_refused()
    {
        using var broker = new MacbethBroker(_root);
        var stream = broker.CreateStream("all");
        Assert.Throws<ArgumentException>(() => stream.Commit("billing\n", 0));
    }
}
