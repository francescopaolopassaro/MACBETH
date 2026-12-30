using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

public sealed class QueueLimitTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-limits-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static MessageEnvelope Message(string text) => new("t/x", Encoding.UTF8.GetBytes(text), 1);

    private static string[] Texts(IEnumerable<Lease> leases) => [.. leases.Select(l => Encoding.UTF8.GetString(l.Message.Payload.Span))];

    [Fact]
    public void A_message_put_in_a_queue_stays_there_across_a_restart_also_when_no_rule_takes_its_topic()
    {
        using (var broker = new MacbethBroker(_root))
        {
            var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")]);
            queue.EnqueueWithPriority(new MessageEnvelope("elsewhere", "direct"u8.ToArray(), 1), 0);
            queue.EnqueueWithPriority(Message("matching"), 0);
        }

        using (var again = new MacbethBroker(_root))
        {
            // Leased when the broker stops: back after the next start.
            Assert.Equal(["direct", "matching"], Texts(again.GetQueue("jobs")!.Dequeue(10)).Order());
        }

        using var third = new MacbethBroker(_root);
        Assert.Equal(["direct", "matching"], Texts(third.GetQueue("jobs")!.Dequeue(10)).Order());
    }

    [Fact]
    public void An_acknowledged_message_put_in_a_queue_does_not_come_back_after_a_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")]);
            queue.EnqueueWithPriority(Message("done"), 0);
            Assert.True(queue.Ack(Assert.Single(queue.Dequeue(1)).Token));
        }

        using var again = new MacbethBroker(_root);
        Assert.Empty(again.GetQueue("jobs")!.Dequeue(10));
    }

    [Fact]
    public void A_replayed_dead_letter_returns_to_its_queue_also_when_no_rule_takes_its_topic()
    {
        using var broker = new MacbethBroker(_root);
        var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")], new QueueOptions { MaxDeliveries = 1 });
        queue.EnqueueWithPriority(new MessageEnvelope("elsewhere", "direct"u8.ToArray(), 1), 0);
        Assert.True(queue.Nack(Assert.Single(queue.Dequeue(1)).Token));
        Assert.Equal(1, broker.ReplayDeadLetters("jobs"));
        Assert.Equal(["direct"], Texts(queue.Dequeue(10)));
    }

    [Fact]
    public void A_replayed_dead_letter_keeps_its_priority_also_after_a_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")], new QueueOptions { MaxDeliveries = 1 });
            queue.EnqueueWithPriority(Message("urgent"), 7);
            Assert.True(queue.Nack(Assert.Single(queue.Dequeue(1)).Token));
        }

        using var again = new MacbethBroker(_root);
        var restored = again.GetQueue("jobs")!;
        restored.EnqueueWithPriority(Message("ordinary"), 0);
        Assert.Equal(1, again.ReplayDeadLetters("jobs"));
        Assert.Equal(["urgent", "ordinary"], Texts(restored.Dequeue(10)));
    }

    [Fact]
    public void A_message_put_in_one_queue_stays_out_of_the_others_and_of_the_streams()
    {
        using var broker = new MacbethBroker(_root);
        var everything = broker.CreateQueue("everything");
        var matching = broker.CreateQueue("matching", [new RoutingRule(ExchangeType.Topic, "jobs/#")]);
        var target = broker.CreateQueue("target", options: new QueueOptions { MaxDeliveries = 1 });
        var stream = broker.CreateStream("all");

        target.EnqueueWithPriority(new MessageEnvelope("jobs/a", "mine"u8.ToArray(), 1), 0);

        Assert.Empty(everything.Dequeue(10));
        Assert.Empty(matching.Dequeue(10));
        Assert.Empty(stream.Read("g", 10).Records);
        var lease = Assert.Single(target.Dequeue(10));
        Assert.Equal("jobs/a", lease.Message.Topic);

        // The same after it was dead-lettered and put back.
        Assert.True(target.Nack(lease.Token));
        Assert.Equal("jobs/a", Assert.Single(broker.ReadDeadLetters("target", 0, 10)).Envelope.Topic);
        Assert.Equal(1, broker.ReplayDeadLetters("target"));
        Assert.Empty(everything.Dequeue(10));
        Assert.Equal("jobs/a", Assert.Single(target.Dequeue(10)).Message.Topic);
    }

    [Fact]
    public void An_exchange_publish_keeps_its_priority_also_after_a_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Direct, string.Empty)]);
            broker.DeclareExchange("events", ExchangeType.Fanout);
            broker.Bind("events", "jobs", "all");
            Assert.Equal(1, broker.PublishToExchange("events", "a", "low"u8.ToArray()));
            Assert.Equal(1, broker.PublishToExchange("events", "a", "high"u8.ToArray(), priority: 7));
            broker.GetQueue("jobs")!.CatchUp();
        }

        using var again = new MacbethBroker(_root);
        var leases = again.GetQueue("jobs")!.Dequeue(10);
        Assert.Equal(["high", "low"], Texts(leases));
        Assert.Equal("a", leases[0].Message.Topic);
    }

    [Fact]
    public void Nothing_is_kept_about_a_message_that_is_gone()
    {
        using var broker = new MacbethBroker(_root);
        var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")], new QueueOptions { MaxDeliveries = 1 });
        queue.EnqueueWithPriority(Message("acked"), 3);
        queue.EnqueueWithPriority(Message("dead"), 2);
        var leases = queue.Dequeue(2);
        Assert.True(queue.Ack(leases[0].Token));
        Assert.True(queue.Nack(leases[1].Token));
        var lines = new List<string>();
        queue.Export(lines);
        Assert.DoesNotContain(lines, l => l.StartsWith("NP ", StringComparison.Ordinal) || l.StartsWith("NA ", StringComparison.Ordinal));
    }

    [Fact]
    public void Past_its_maximum_length_a_queue_dead_letters_the_oldest_of_the_lowest_priority()
    {
        using (var broker = new MacbethBroker(_root))
        {
            var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")], new QueueOptions { MaxLength = 3 });
            queue.EnqueueWithPriority(Message("urgent"), 9);
            for (var i = 0; i < 600; i++) broker.Publish(Message("m" + i));
            Assert.Equal(["urgent", "m598"], Texts(queue.Dequeue(2)));
            Assert.Equal(598, broker.ReadDeadLetters("jobs", 0, 1000).Count);
        }

        // The dropped ones stay dropped, and the limit stays.
        using var reopened = new MacbethBroker(_root);
        var again = reopened.GetQueue("jobs")!;
        Assert.Equal(3, again.Options.MaxLength);
        Assert.Equal(["urgent", "m598", "m599"], Texts(again.Dequeue(10)));
        Assert.Throws<ArgumentOutOfRangeException>(() => reopened.CreateQueue("bad", options: new QueueOptions { MaxLength = 0 }));
    }
}
