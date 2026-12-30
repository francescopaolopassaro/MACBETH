using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

public sealed class RetainedTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-retained-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static MessageEnvelope Message(string topic, string text) =>
        new(topic, Encoding.UTF8.GetBytes(text), 5, "k") { DeliveryQos = 1 };

    [Fact]
    public void Retained_messages_survive_a_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.Publish(Message("home/a", "one"), retain: true);
            broker.Publish(Message("home/a", "two"), retain: true);
            broker.Publish(Message("home/b", "gone"), retain: true);
            broker.Publish(Message("home/b", ""), retain: true);
        }

        using var reopened = new MacbethBroker(_root);
        var retained = Assert.Single(reopened.GetRetained("home/#"));
        Assert.Equal(("home/a", "two", 5L, "k", (byte)1),
            (retained.Topic, Encoding.UTF8.GetString(retained.Payload.Span), retained.TimestampMs, retained.Key, retained.DeliveryQos));
    }

    [Fact]
    public void The_retained_file_does_not_grow_with_every_update_and_a_torn_line_is_dropped()
    {
        var file = Path.Combine(_root, "retained.log");
        using (var broker = new MacbethBroker(_root))
        {
            for (var i = 0; i < 1500; i++) broker.Publish(Message("t/x", "v" + i), retain: true);
        }

        Assert.InRange(File.ReadAllLines(file).Length, 1, 1100);
        File.AppendAllText(file, "dC95 5 torn"); // the process stopped in the middle of a write
        using (var broker = new MacbethBroker(_root))
        {
            broker.Publish(Message("t/z", "after"), retain: true);
        }

        using var reopened = new MacbethBroker(_root);
        Assert.Equal(["after", "v1499"], reopened.GetRetained("#").Select(m => Encoding.UTF8.GetString(m.Payload.Span)).Order());
    }
}
