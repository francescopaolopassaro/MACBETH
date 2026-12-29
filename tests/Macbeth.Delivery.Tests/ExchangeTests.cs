using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

/// <summary>The same scenario as <c>exchanges_route_to_bound_queues</c> on the Rust server.</summary>
public sealed class ExchangeTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-exchange", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static string[] Take(MacbethBroker broker, string queue) =>
        broker.GetQueue(queue)!.Dequeue(100).Select(l => Encoding.UTF8.GetString(l.Message.Payload.Span)).ToArray();

    private static int Send(MacbethBroker broker, string exchange, string key, string text) =>
        broker.PublishToExchange(exchange, key, Encoding.UTF8.GetBytes(text));

    [Fact]
    public void Exchanges_route_to_bound_queues()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.CreateQueue("eu");
            broker.CreateQueue("all");
            broker.DeclareExchange("orders", ExchangeType.Topic);
            broker.DeclareExchange("news", ExchangeType.Fanout);
            Assert.Equal(0, Send(broker, "orders", "eu/it", "before-binding"));
            broker.Bind("orders", "eu", "eu/+");
            broker.Bind("orders", "all", "#");
            broker.Bind("news", "all", "ignored");

            Assert.Equal(2, Send(broker, "orders", "eu/it", "one"));
            Assert.Equal(1, Send(broker, "orders", "us/ny", "two"));
            Assert.Equal(1, Send(broker, "news", "anything", "three"));
            Assert.True(broker.Unbind("orders", "eu", "eu/+"));
            Assert.Equal(1, Send(broker, "orders", "eu/it", "after-unbind"));
        }

        // Bindings and the offsets they cover survive a restart.
        using var again = new MacbethBroker(_root);
        var lease = Assert.Single(again.GetQueue("eu")!.Dequeue(10));
        Assert.Equal(("eu/it", "one"), (lease.Message.Topic, Encoding.UTF8.GetString(lease.Message.Payload.Span)));
        Assert.Equal(["one", "two", "three", "after-unbind"], Take(again, "all"));
    }

    [Fact]
    public void Exchange_messages_stay_out_of_queues_without_bindings_and_cannot_be_forged()
    {
        using var broker = new MacbethBroker(_root);
        broker.CreateQueue("plain");
        broker.CreateQueue("bound");
        broker.DeclareExchange("x", ExchangeType.Direct);
        broker.Bind("x", "bound", "k");
        Send(broker, "x", "k", "routed");
        Assert.Empty(Take(broker, "plain"));
        Assert.Equal(["routed"], Take(broker, "bound"));

        Assert.Throws<ArgumentException>(() => broker.Publish(new MessageEnvelope("$x/x/k", "forged"u8.ToArray(), 0)));
        Assert.Throws<ArgumentException>(() => broker.DeclareExchange("x", ExchangeType.Fanout));
        Assert.Throws<KeyNotFoundException>(() => broker.Bind("x", "missing", "k"));
        Assert.Throws<KeyNotFoundException>(() => Send(broker, "missing", "k", "v"));
    }
}
