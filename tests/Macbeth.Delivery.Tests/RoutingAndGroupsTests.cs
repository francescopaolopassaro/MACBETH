using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

public sealed class RoutingAndGroupsTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-routing", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public void Headers_exchanges_and_exchange_bindings_route()
    {
        using var broker = new MacbethBroker(_root);
        var pdf = broker.CreateQueue("pdf");
        var urgent = broker.CreateQueue("urgent");
        broker.DeclareExchange("docs", ExchangeType.Headers);
        broker.DeclareExchange("alarms", ExchangeType.Fanout);
        broker.Bind("docs", "pdf", "all,type=pdf,lang=it");
        broker.Bind("docs", "x:alarms", "any,prio=high,prio=max");
        broker.Bind("alarms", "urgent", "-");
        broker.Bind("alarms", "x:docs", "-"); // a cycle is allowed and followed once
        Assert.Throws<ArgumentException>(() => broker.Bind("docs", "pdf", "type=pdf"));
        Assert.Throws<KeyNotFoundException>(() => broker.Bind("docs", "x:missing", "all,a=1"));

        var bytes = Encoding.UTF8.GetBytes("hi");
        Assert.Equal(1, broker.PublishToExchange("docs", "type=pdf,lang=it", bytes));
        Assert.Equal(0, broker.PublishToExchange("docs", "type=pdf", bytes)); // all of the headers are asked
        Assert.Equal(1, broker.PublishToExchange("docs", "prio=high", bytes)); // through the other exchange
        Assert.Equal("type=pdf,lang=it", Assert.Single(pdf.Dequeue(10)).Message.Topic);
        Assert.Equal("prio=high", Assert.Single(urgent.Dequeue(10)).Message.Topic);
    }

    [Fact]
    public void Rebalancing_is_sticky_and_partitions_can_be_added()
    {
        using (var broker = new MacbethBroker(_root))
        {
            var topic = broker.CreatePartitionedTopic("orders", 6);
            int[] Held(string member) => [.. topic.Heartbeat("g", member).Partitions];
            topic.Join("g", "a");
            topic.Join("g", "b");
            var (a, b) = (Held("a"), Held("b"));
            Assert.Equal((3, 3), (a.Length, b.Length));
            topic.Join("g", "c");
            var (a2, b2, c) = (Held("a"), Held("b"), Held("c"));
            Assert.Equal((2, 2, 2), (a2.Length, b2.Length, c.Length));
            Assert.Subset(a.ToHashSet(), a2.ToHashSet()); // nobody gets a new one needlessly
            Assert.Subset(b.ToHashSet(), b2.ToHashSet());
            topic.Leave("g", "c");
            Assert.Subset(Held("a").ToHashSet(), a2.ToHashSet()); // what one had, it keeps

            var generation = topic.Heartbeat("g", "a").Generation;
            topic.AddPartitions(8);
            Assert.Throws<ArgumentOutOfRangeException>(() => topic.AddPartitions(4));
            Assert.Throws<GroupRebalanceException>(() => topic.Poll("g", "a", generation, 10));
            Assert.Equal((4, 4), (Held("a").Length, Held("b").Length));
        }

        using var again = new MacbethBroker(_root);
        Assert.Equal(8, again.GetPartitionedTopic("orders")!.PartitionCount);
    }

    [Fact]
    public async Task Long_polling_returns_as_soon_as_there_is_something()
    {
        using var broker = new MacbethBroker(_root);
        var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Direct, "jobs/new")]);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        Assert.Empty(await queue.DequeueAsync(1, TimeSpan.FromMilliseconds(200)));
        Assert.True(clock.ElapsedMilliseconds >= 190);

        var waiting = queue.DequeueAsync(1, TimeSpan.FromSeconds(10));
        broker.Publish(new MessageEnvelope("other", "no"u8.ToArray(), 1)); // not for this queue
        broker.Publish(new MessageEnvelope("jobs/new", "yes"u8.ToArray(), 1));
        Assert.Equal("yes", Encoding.UTF8.GetString(Assert.Single(await waiting).Message.Payload.Span));

        var topic = broker.CreatePartitionedTopic("orders", 1);
        var member = topic.Join("g", "a");
        var polling = topic.PollAsync("g", "a", member.Generation, 10, TimeSpan.FromSeconds(10));
        await Task.Delay(50);
        Assert.False(polling.IsCompleted);
        topic.Publish(new MessageEnvelope("orders", "o"u8.ToArray(), 1));
        Assert.Single(await polling);
    }
}
