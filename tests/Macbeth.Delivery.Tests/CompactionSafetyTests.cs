using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

/// <summary>Compaction of the main log removes only what nobody can still be owed.</summary>
public sealed class CompactionSafetyTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "macbeth-compaction", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private MacbethBroker Broker() => new(Path.Combine(_dir, "data"));

    private static MessageEnvelope Message(string topic, string text, string key) =>
        new(topic, Encoding.UTF8.GetBytes(text), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), key);

    private static List<string> Records(MacbethBroker broker) =>
        broker.Log.Read(0, 100).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span)).ToList();

    [Fact]
    public void The_same_key_in_two_topics_is_two_keys()
    {
        using var broker = Broker();
        broker.Publish(Message("orders", "order 1", "1"));
        broker.Publish(Message("users", "user 1", "1"));
        broker.Publish(Message("orders", "order 1, again", "1"));

        broker.CompactLog();

        Assert.Equal(["user 1", "order 1, again"], Records(broker));
    }

    [Fact]
    public void What_a_queue_still_holds_stays()
    {
        using var broker = Broker();
        var queue = broker.CreateQueue("work", [new RoutingRule(ExchangeType.Topic, "w/#")]);
        broker.Publish(Message("w/1", "first", "k"));
        broker.Publish(Message("w/1", "second", "k"));

        broker.CompactLog();

        var got = queue.Dequeue(10);
        Assert.Equal(["first", "second"], got.Select(l => Encoding.UTF8.GetString(l.Message.Payload.Span)));

        // Once acknowledged they are ordinary records again.
        foreach (var lease in got) Assert.True(queue.Ack(lease.Token));
        broker.CompactLog();
        Assert.Equal(["second"], Records(broker));
    }

    [Fact]
    public void Records_of_an_exchange_are_not_compacted()
    {
        using var broker = Broker();
        broker.DeclareExchange("ex", ExchangeType.Topic);
        broker.CreateStream("all", []);
        broker.CreateQueue("bound", [new RoutingRule(ExchangeType.Direct, "")]);
        broker.Bind("ex", "bound", "a.b");
        broker.PublishToExchange("ex", "a.b", "one"u8.ToArray());
        broker.PublishToExchange("ex", "a.b", "two"u8.ToArray());
        var queue = broker.GetQueue("bound")!;
        foreach (var lease in queue.Dequeue(10)) queue.Ack(lease.Token);

        broker.CompactLog();

        Assert.Equal(["one", "two"], Records(broker));
    }
}
