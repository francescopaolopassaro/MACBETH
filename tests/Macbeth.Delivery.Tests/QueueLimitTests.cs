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
