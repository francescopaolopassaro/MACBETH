using System.Text;
using Macbeth.Core;

namespace Macbeth.Delivery.Tests;

/// <summary>The same scenarios as the tests of the Rust <c>snapshot</c> module.</summary>
public sealed class SnapshotTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-snapshot", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private MacbethBroker Broker(string name) => new(Path.Combine(_root, name));

    private static MessageEnvelope Message(string topic) => new(topic, "hi"u8.ToArray(), 1);

    private static string[] Topics(MacbethBroker broker) => [.. broker.Log.Read(0, 5000).Select(r => r.Envelope.Topic)];

    /// <summary>Sends chunks until the snapshot is whole, or until <paramref name="stop"/> chunks were taken.</summary>
    private static bool Transfer(MacbethBroker from, SnapshotMeta meta, List<string> lines, MacbethBroker.SnapshotInstall install, int stop, string have = "")
    {
        for (var i = 0; i < stop; i++)
        {
            var (at, done, chunk) = from.Chunk(meta, lines, have);
            // A chunk that arrives twice must change nothing.
            install.Take(meta.Index, at, chunk);
            install.Take(meta.Index, at, chunk);
            if (install.Complete(done, at, chunk.Count)) return true;
            have = install.Have();
        }

        return false;
    }

    private (MacbethBroker From, SnapshotMeta Meta, List<string> Lines) Source()
    {
        var from = Broker("from");
        for (var i = 0; i < 1200; i++) from.Publish(Message("t/" + i));
        var queue = from.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")], new QueueOptions { DefaultLeaseDuration = TimeSpan.FromMinutes(10) });
        queue.Dequeue(2);
        from.DeclareExchange("ev", ExchangeType.Fanout);
        from.Bind("ev", "jobs", "x");
        var orders = from.CreatePartitionedTopic("orders", 3);
        for (var i = 0; i < 700; i++) orders.Publish(new MessageEnvelope("orders", "hi"u8.ToArray(), 1), "p", i);
        from.CreateStream("audit", [new RoutingRule(ExchangeType.Topic, "t/#")]).Commit("g", 5);
        var lines = from.ExportState();
        return (from, new SnapshotMeta(10, 1, from.Log.NextOffset), lines);
    }

    [Fact]
    public void A_node_that_catches_up_by_snapshot_gets_the_mqtt_properties_of_the_messages()
    {
        using var from = Broker("from");
        from.Publish(Message("t/1") with { Properties = new byte[] { 7, 8 } });
        var lines = from.ExportState();
        using var to = Broker("to");
        var install = new MacbethBroker.SnapshotInstall(to, 10);
        var added = new List<MessageEnvelope>();
        var have = string.Empty;
        for (var done = false; !done;)
        {
            var (at, last, chunk) = from.Chunk(new SnapshotMeta(10, 1, from.Log.NextOffset), lines, have);
            added.AddRange(install.Take(10, at, chunk));
            done = install.Complete(last, at, chunk.Count);
            have = install.Have();
        }

        // What is announced to subscribers, and what stays in the log.
        Assert.Equal(new byte[] { 7, 8 }, Assert.Single(added).Properties.ToArray());
        Assert.Equal(new byte[] { 7, 8 }, Assert.Single(to.Log.Read(0, 10)).Envelope.Properties.ToArray());
    }

    [Fact]
    public void A_snapshot_moves_the_whole_state_and_an_unfinished_one_leaves_nothing()
    {
        var (from, meta, lines) = Source();
        using var source = from;
        using var to = Broker("to");

        // Stopped half way: the logs go back to what they were.
        to.Publish(Message("t/0"));
        var install = new MacbethBroker.SnapshotInstall(to, meta.Index);
        Assert.False(Transfer(from, meta, lines, install, 5));
        Assert.True(to.Log.NextOffset > 1);
        install.Abort();
        Assert.Equal(1, to.Log.NextOffset);
        Assert.Equal(["H 1", "NH"], to.ExportState());

        install = new MacbethBroker.SnapshotInstall(to, meta.Index);
        Assert.True(Transfer(from, meta, lines, install, 100));
        to.LoadState(install.Lines);
        Assert.Equal(lines, to.ExportState());
        Assert.Equal(Topics(from), Topics(to));
        Assert.Equal(from.GetQueue("jobs")!.Stats(), to.GetQueue("jobs")!.Stats());
        Assert.True(to.GetPartitionedTopic("orders")!.Publish(new MessageEnvelope("orders", "hi"u8.ToArray(), 1), "p", 699).Duplicate);
    }

    /// <summary>The leader remembers what a follower said it had; the follower may since have lost it (wiped and restarted).</summary>
    [Theory]
    [InlineData("I=10;M=29")]
    [InlineData("I=10;M=1200;orders/0=234;orders/1=233;orders/2=233;!jobs=0")]
    [InlineData("I=10;M=1200;orders/0=234;orders/1=233;orders/2=233;!jobs=0;K=3")]
    public void A_leader_with_stale_knowledge_of_a_follower_still_gives_it_everything(string stale)
    {
        var (from, meta, lines) = Source();
        using var source = from;
        using var to = Broker("to");
        var install = new MacbethBroker.SnapshotInstall(to, meta.Index);
        Assert.True(Transfer(from, meta, lines, install, 100, stale), "never completed");
        to.LoadState(install.Lines);
        Assert.Equal(meta.Main, to.Log.NextOffset);
        Assert.Equal(lines, to.ExportState());
    }
}
