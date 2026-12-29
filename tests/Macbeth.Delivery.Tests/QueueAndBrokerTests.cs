using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery.Tests;

public sealed class QueueAndBrokerTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-delivery", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public void Queue_ack_moves_watermark_and_nothing_is_redelivered()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("jobs/a", "1"));
        var queue = broker.CreateQueue("jobs");

        var lease = queue.Dequeue(1).Single();
        Assert.True(queue.Ack(lease.Token));
        Assert.Empty(queue.Dequeue(10));
        Assert.Equal(1, queue.Stats().Watermark);
    }

    [Fact]
    public void Watermark_does_not_pass_an_unacked_message()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("jobs/a", "1"));
        broker.Publish(Msg("jobs/a", "2"));
        var queue = broker.CreateQueue("jobs");

        var first = queue.Dequeue(1).Single();
        var second = queue.Dequeue(1).Single();
        queue.Ack(second.Token);

        Assert.Equal(0, queue.Stats().Watermark);
        queue.Ack(first.Token);
        Assert.Equal(2, queue.Stats().Watermark);
    }

    [Fact]
    public void Expired_lease_is_redelivered_with_next_attempt()
    {
        long now = 1_000;
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("jobs/a", "1"));
        var queue = new QueueLeaseEngine("manual", broker.Log, Path.Combine(_root, "manual"), clockMs: () => now);

        var first = queue.Dequeue(1, TimeSpan.FromSeconds(5)).Single();
        now += 6_000;
        var second = queue.Dequeue(1, TimeSpan.FromSeconds(5)).Single();

        Assert.Equal(first.Offset, second.Offset);
        Assert.Equal(2, second.Attempt);
        Assert.False(queue.Ack(first.Token), "the expired token must no longer be valid");
        Assert.True(queue.Ack(second.Token));
        queue.Dispose();
    }

    [Fact]
    public void Nack_with_delay_hides_message_until_due()
    {
        long now = 0;
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("jobs/a", "1"));
        var queue = new QueueLeaseEngine("delayed", broker.Log, Path.Combine(_root, "delayed"), clockMs: () => now);

        var lease = queue.Dequeue(1).Single();
        Assert.True(queue.Nack(lease.Token, TimeSpan.FromSeconds(10)));
        Assert.Empty(queue.Dequeue(1));

        now = 10_000;
        Assert.Single(queue.Dequeue(1));
        queue.Dispose();
    }

    [Fact]
    public void Message_is_dead_lettered_after_max_deliveries_and_can_be_replayed()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("alerts/x", "boom"));
        var queue = broker.CreateQueue("alerts", options: new QueueOptions { MaxDeliveries = 2 });

        for (var i = 0; i < 2; i++)
        {
            var lease = queue.Dequeue(1).Single();
            queue.Nack(lease.Token);
        }

        Assert.Empty(queue.Dequeue(1));
        var dead = broker.ReadDeadLetters("alerts", 0, 10);
        Assert.Single(dead);
        Assert.Equal("boom", Encoding.UTF8.GetString(dead[0].Envelope.Payload.Span));

        Assert.Equal(1, broker.ReplayDeadLetters("alerts"));
        Assert.Single(queue.Dequeue(1));
    }

    [Fact]
    public void Queue_state_survives_restart_and_inflight_lease_returns_to_ready()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.Publish(Msg("jobs/a", "1"));
            broker.Publish(Msg("jobs/a", "2"));
            var queue = broker.CreateQueue("jobs");
            var done = queue.Dequeue(1).Single();
            queue.Ack(done.Token);
            queue.Dequeue(1); // leased but never acknowledged: simulates a crash
        }

        using var reopened = new MacbethBroker(_root);
        var resumedQueue = reopened.GetQueue("jobs")!;
        var remaining = resumedQueue.Dequeue(10);
        Assert.Single(remaining);
        Assert.Equal(1, remaining[0].Offset);
    }

    [Fact]
    public void Stream_reads_do_not_mutate_and_commit_persists()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.Publish(Msg("t/1", "a"));
            broker.Publish(Msg("t/2", "b"));
            var stream = broker.CreateStream("all");

            var batch = stream.Read("g1", 1);
            Assert.Single(batch.Records);
            Assert.Equal(1, batch.NextOffset);
            Assert.Equal(0, stream.GetCommitted("g1"));

            stream.Commit("g1", batch.NextOffset);
        }

        using var reopened = new MacbethBroker(_root);
        var resumed = reopened.GetStream("all")!;
        Assert.Equal(1, resumed.GetCommitted("g1"));
        Assert.Single(resumed.Read("g1", 10).Records);
    }

    [Fact]
    public void Stream_rules_filter_records_for_consumer()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("sensors/a", "1"));
        broker.Publish(Msg("alarms/a", "2"));
        var stream = broker.CreateStream("sensors", [new RoutingRule(ExchangeType.Topic, "sensors/#")]);

        var batch = stream.Read("g", 10);
        Assert.Single(batch.Records);
        Assert.Equal("sensors/a", batch.Records[0].Envelope.Topic);
    }

    [Fact]
    public void Broker_definitions_survive_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.CreateStream("s1");
            broker.CreateQueue("q1", [new RoutingRule(ExchangeType.Direct, "a/b")]);
        }

        using var reopened = new MacbethBroker(_root);
        Assert.Contains("s1", reopened.ListStreams());
        Assert.Contains("q1", reopened.ListQueues());
        Assert.Equal("a/b", reopened.GetQueue("q1")!.Rules.Single().Pattern);
    }

    [Fact]
    public void Publish_raises_event_for_live_consumers()
    {
        using var broker = new MacbethBroker(_root);
        MessageEnvelope? seen = null;
        broker.MessagePublished += m => seen = m;

        broker.Publish(Msg("live/x", "hi"));
        Assert.NotNull(seen);
        Assert.Equal("live/x", seen!.Topic);
    }

    [Fact]
    public void Compaction_keeps_latest_per_key_and_offsets()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(new MessageEnvelope("state/a", Encoding.UTF8.GetBytes("v1"), 1, Key: "a"));
        broker.Publish(new MessageEnvelope("state/a", Encoding.UTF8.GetBytes("v2"), 2, Key: "a"));
        broker.Publish(new MessageEnvelope("state/b", Encoding.UTF8.GetBytes("v1"), 3, Key: "b"));
        broker.Publish(new MessageEnvelope("state/b", ReadOnlyMemory<byte>.Empty, 4, Key: "b")); // tombstone
        broker.Publish(Msg("events/x", "no-key"));

        broker.ApplyRetention();

        var records = broker.Log.Read(0, 100);
        Assert.Equal(2, records.Count);
        Assert.Equal("v2", Encoding.UTF8.GetString(records[0].Envelope.Payload.Span));
        Assert.Equal(1, records[0].Offset);
        Assert.Equal("no-key", Encoding.UTF8.GetString(records[1].Envelope.Payload.Span));
        Assert.Equal(4, records[1].Offset);
        Assert.Equal(5, broker.Log.NextOffset);
    }

    [Fact]
    public void Retention_removes_oldest_segments_only()
    {
        var options = new BrokerOptions
        {
            LogOptions = new PartitionLogOptions { SegmentMaxBytes = 300, FlushOnAppend = false },
            RetentionMaxBytes = 600,
        };
        using var broker = new MacbethBroker(_root, options);
        for (var i = 0; i < 40; i++)
        {
            broker.Publish(Msg("r/x", $"payload-{i:D3}"));
        }

        var removed = broker.ApplyRetention();
        Assert.True(removed > 0);
        Assert.True(broker.Log.EarliestOffset > 0);
        Assert.Equal(40, broker.Log.NextOffset);
    }

    private static MessageEnvelope Msg(string topic, string payload) =>
        new(topic, Encoding.UTF8.GetBytes(payload), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    [Fact]
    public void Messages_older_than_the_ttl_go_to_dead_letters_and_are_never_delivered()
    {
        using var broker = new MacbethBroker(_root);
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        broker.Publish(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("old"), now - 600_000));
        broker.Publish(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("fresh"), now));
        var queue = broker.CreateQueue("jobs", options: new QueueOptions { MessageTtl = TimeSpan.FromMinutes(1) });

        var delivered = queue.Dequeue(5);
        var lease = Assert.Single(delivered);
        Assert.Equal("fresh", Encoding.UTF8.GetString(lease.Message.Payload.Span));

        var dead = broker.ReadDeadLetters("jobs", 0, 10);
        var record = Assert.Single(dead);
        Assert.Equal("old", Encoding.UTF8.GetString(record.Envelope.Payload.Span));
    }

    [Fact]
    public void Dead_letter_exchange_routes_the_failed_message_to_another_queue()
    {
        using var broker = new MacbethBroker(_root);
        broker.Publish(Msg("jobs/a", "broken"));
        var jobs = broker.CreateQueue("jobs", options: new QueueOptions { MaxDeliveries = 1, DeadLetterTopic = "dlx/jobs" });
        var failed = broker.CreateQueue("failed", rules: [new RoutingRule(ExchangeType.Topic, "dlx/jobs")]);

        var lease = jobs.Dequeue(1).Single();
        Assert.True(jobs.Nack(lease.Token));

        var routed = failed.Dequeue(5).Single();
        Assert.Equal("broken", Encoding.UTF8.GetString(routed.Message.Payload.Span));
        Assert.Equal("dlx/jobs", routed.Message.Topic);
    }

    [Fact]
    public void Consumer_group_resumes_from_its_committed_offset_after_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.Publish(Msg("orders/a", "1"));
            broker.Publish(Msg("orders/a", "2"));
            broker.Publish(Msg("orders/a", "3"));
            var stream = broker.CreateStream("orders");
            var batch = stream.Read("billing", 2);
            Assert.Equal(2, batch.Records.Count);
            stream.Commit("billing", batch.NextOffset);
        }

        using var reopened = new MacbethBroker(_root);
        var resumed = reopened.GetStream("orders")!;
        Assert.Equal(2, resumed.GetCommitted("billing"));
        var next = resumed.Read("billing", 10);
        var record = Assert.Single(next.Records);
        Assert.Equal("3", Encoding.UTF8.GetString(record.Envelope.Payload.Span));
        Assert.Contains("billing", resumed.ListGroups());
        Assert.Equal(1, resumed.Lag("billing")); // one record ("3") is still ahead of the committed offset
    }

    [Fact]
    public void Higher_priority_is_delivered_first_and_equal_priority_keeps_arrival_order()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "prio-broker"));
        using var queue = new QueueLeaseEngine("prio", broker.Log, Path.Combine(_root, "prio"), clockMs: () => 0);

        queue.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("low1"), 1), 0);
        queue.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("high"), 2), 9);
        queue.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("low2"), 3), 0);
        queue.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("mid"), 4), 5);

        var order = queue.Dequeue(4).Select(l => Encoding.UTF8.GetString(l.Message.Payload.ToArray())).ToList();
        Assert.Equal(new[] { "high", "mid", "low1", "low2" }, order);
    }

    [Fact]
    public void Priority_survives_a_restart_of_the_queue_engine()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "durable-prio-broker"));
        var stateDir = Path.Combine(_root, "durable-prio");
        using (var first = new QueueLeaseEngine("dprio", broker.Log, stateDir, clockMs: () => 0))
        {
            first.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("low"), 1), 0);
            first.EnqueueWithPriority(new MessageEnvelope("jobs/a", Encoding.UTF8.GetBytes("urgent"), 2), 9);
        }

        using var second = new QueueLeaseEngine("dprio", broker.Log, stateDir, clockMs: () => 0);
        var order = second.Dequeue(2).Select(l => Encoding.UTF8.GetString(l.Message.Payload.ToArray())).ToList();
        Assert.Equal(new[] { "urgent", "low" }, order);
    }
}
