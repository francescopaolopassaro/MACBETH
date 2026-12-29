using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

public sealed class TransactionTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-txn", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static MessageEnvelope Message(string topic, string text) => new(topic, Encoding.UTF8.GetBytes(text), 1);

    private static string[] Texts(MacbethBroker broker) =>
        [.. broker.Log.Read(0, 100).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span))];

    [Fact]
    public void Messages_and_offsets_take_effect_together()
    {
        using var broker = new MacbethBroker(_root);
        var orders = broker.CreatePartitionedTopic("orders", 1);
        var bills = broker.CreatePartitionedTopic("bills", 1);
        orders.Publish(new MessageEnvelope("orders", "o1"u8.ToArray(), 1));
        var join = orders.Join("billing", "worker");

        var result = broker.BeginTransaction()
            .PublishToTopic("bills", "bill-1"u8.ToArray())
            .Publish(Message("audit/bills", "a1"))
            .CommitOffset("orders", "billing", "worker", join.Generation, 0, 1)
            .Commit();

        Assert.Equal([0L], result.Offsets);
        Assert.Equal(0, result.Partitioned[0].Offset);
        Assert.Equal(0, orders.Lag("billing"));
        Assert.Single(bills.Read(0, 0, 10));
        Assert.Equal(["a1"], Texts(broker));
    }

    [Fact]
    public void A_refused_step_leaves_nothing_behind()
    {
        using var broker = new MacbethBroker(_root);
        var orders = broker.CreatePartitionedTopic("orders", 1);
        var join = orders.Join("billing", "worker");

        var stale = broker.BeginTransaction()
            .Publish(Message("a", "x"))
            .PublishToTopic("orders", "y"u8.ToArray())
            .CommitOffset("orders", "billing", "worker", join.Generation + 1, 0, 0);
        Assert.Throws<GroupRebalanceException>(() => stale.Commit());
        Assert.Throws<KeyNotFoundException>(() => broker.BeginTransaction().Publish(Message("a", "x")).PublishToTopic("nope", "y"u8.ToArray()).Commit());
        Assert.Throws<ArgumentException>(() => broker.BeginTransaction().Publish(Message("a", "x")).Publish(Message("bad/#", "y")).Commit());

        Assert.Empty(Texts(broker));
        Assert.Empty(orders.Read(0, 0, 10));
        Assert.False(File.Exists(Path.Combine(_root, "transaction.journal")));
    }

    [Fact]
    public void A_retry_with_the_same_sequence_is_applied_once_also_after_a_restart()
    {
        using (var broker = new MacbethBroker(_root))
        {
            Assert.False(broker.BeginTransaction().Publish(Message("a", "x")).Commit("app", 1).Duplicate);
            Assert.True(broker.BeginTransaction().Publish(Message("a", "x")).Commit("app", 1).Duplicate);
        }

        using var again = new MacbethBroker(_root);
        Assert.True(again.BeginTransaction().Publish(Message("a", "x")).Commit("app", 1).Duplicate);
        Assert.False(again.BeginTransaction().Publish(Message("a", "z")).Commit("app", 2).Duplicate);
        Assert.Equal(["x", "z"], Texts(again));
    }

    [Fact]
    public void A_transaction_cut_by_a_crash_is_completed_at_start()
    {
        using (var broker = new MacbethBroker(_root))
        {
            broker.CreatePartitionedTopic("orders", 1);
            broker.Publish(Message("t", "first")); // the part that had been applied before the crash
        }

        static string B(string s) => Convert.ToBase64String(Encoding.UTF8.GetBytes(s));
        File.WriteAllText(Path.Combine(_root, "transaction.journal"),
            $"L 0 1 {B("t")} - {B("first")}\nL 1 1 {B("t")} - {B("second")}\nP 0 0 1 {B("orders")} - {B("third")}\nO orders g 0 1\nI app 7\n");

        using var recovered = new MacbethBroker(_root);
        Assert.Equal(["first", "second"], Texts(recovered));
        var topic = recovered.GetPartitionedTopic("orders")!;
        Assert.Single(topic.Read(0, 0, 10));
        Assert.Equal(0, topic.Lag("g"));
        Assert.True(recovered.BeginTransaction().Publish(Message("t", "again")).Commit("app", 7).Duplicate);
        Assert.False(File.Exists(Path.Combine(_root, "transaction.journal")));
    }
}
