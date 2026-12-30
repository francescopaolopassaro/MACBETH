using Macbeth.Core.Security;
using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using Macbeth.Protocol.Mqtt;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class ClusterTests : IDisposable
{
    private const string Token = "cluster-token-0123456789";
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-cluster", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
            // a killed server may still hold a file for a moment
        }
    }

    private static X509Certificate2 Pfx(string name)
    {
        using var pem = X509Certificate2.CreateFromPemFile(RustMqttInteropTests.FixturePath(name + ".pem"), RustMqttInteropTests.FixturePath(name + "-key.pem"));
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }

    private static ClusterTls Tls() => new(Pfx("server"), Pfx("client"), X509CertificateLoader.LoadCertificateFromFile(RustMqttInteropTests.FixturePath("ca.pem")));

    private (MacbethBroker Broker, ClusterNode Node) Start(int i, int[] ports, ClusterTls? tls, long snapshotEntries = 10_000, BrokerOptions? options = null, int[]? peers = null, int groups = 0)
    {
        var broker = new MacbethBroker(Path.Combine(_root, "n" + i), (options ?? new BrokerOptions()) with { Replicated = true });
        var node = ClusterNode.Start(broker, new ClusterOptions
        {
            NodeId = "n" + i,
            Listen = "127.0.0.1:" + ports[i],
            // With `peers` given, this node joins a cluster of those.
            Peers = (peers ?? Enumerable.Range(0, ports.Length).ToArray()).Where(o => o != i).ToDictionary(o => "n" + o, o => "localhost:" + ports[o]),
            Join = peers is not null,
            Token = Token,
            Tls = tls,
            SnapshotEntries = snapshotEntries,
            PartitionGroups = groups,
        });
        return (broker, node);
    }

    private static async Task<T> WaitAsync<T>(string what, Func<T?> check) where T : class
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            if (check() is { } value) return value;
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), "timed out waiting for " + what);
            await Task.Delay(50);
        }
    }

    private static MessageEnvelope Message(string text) => new("t/x", Encoding.UTF8.GetBytes(text), 1);

    private static string[] Texts(MacbethBroker broker) => [.. broker.Log.Read(0, 100).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span))];

    [Fact]
    public async Task The_line_protocol_serves_a_cluster_and_followers_say_who_leads()
    {
        int[] ports = [19171, 19172, 19173];
        var nodes = Enumerable.Range(0, 3).Select(i => Start(i, ports, tls: null)).ToArray();
        var servers = nodes.Select(n => new Protocol.Line.LineServer(n.Broker, new Protocol.Line.LineServerOptions { Port = 0 })).ToArray();
        try
        {
            foreach (var server in servers) server.Start();
            var leader = int.Parse(await WaitAsync("a leader", () => Enumerable.Range(0, 3).Where(i => nodes[i].Node.Role == RaftRole.Leader).Select(i => i.ToString()).FirstOrDefault()));
            var follower = (leader + 1) % 3;
            await WaitAsync("a known leader", () => nodes[follower].Node.Leader);

            await using var client = await MacbethRustClient.ConnectAsync("127.0.0.1", servers[leader].LocalPort);
            Assert.True(await client.CreateQueueAsync("jobs"));
            await client.QueueEnqueueAsync("jobs", "t/x", "one"u8.ToArray());
            await WaitAsync("the queue on the follower", () => nodes[follower].Broker.GetQueue("jobs"));

            await using var other = await MacbethRustClient.ConnectAsync("127.0.0.1", servers[follower].LocalPort);
            Assert.Empty(await other.ReadAsync(1_000_000, 10));
            var refused = await Assert.ThrowsAnyAsync<Exception>(() => other.PublishAsync("t/x", "two"u8.ToArray()));
            Assert.Contains("not leader n" + leader, refused.Message);

            var lease = Assert.Single(await client.QueueDequeueAsync("jobs", 10));
            Assert.True(await client.QueueAckAsync("jobs", lease.Token));

            // A replayed dead letter goes back to its queue on every node.
            Assert.True(await client.CreateQueueAsync("fragile", maxDeliveries: 1));
            await client.QueueEnqueueAsync("fragile", "t/elsewhere", "again"u8.ToArray());
            var failed = Assert.Single(await client.QueueDequeueAsync("fragile", 1));
            Assert.True(await client.QueueNackAsync("fragile", failed.Token));
            Assert.Equal(1, await client.QueueReplayAsync("fragile"));
            await WaitAsync("the replay on the follower", () => nodes[follower].Broker.GetQueue("fragile")?.Stats().Ready == 1 ? "ok" : null);
            Assert.Equal("again", Encoding.UTF8.GetString(Assert.Single(await client.QueueDequeueAsync("fragile", 1)).Payload));

            // What an exchange routed is counted at once, before any consumer asks, as on the Rust server.
            await client.DeclareExchangeAsync("events", "fanout");
            await client.BindAsync("events", "jobs", "all");
            await client.PublishToExchangeAsync("events", "a/b", "routed"u8.ToArray());
            Assert.Equal(1, (await client.QueueStatsAsync("jobs")).Ready);
        }
        finally
        {
            foreach (var server in servers) await server.DisposeAsync();
            foreach (var (broker, node) in nodes)
            {
                node.Dispose();
                broker.Dispose();
            }
        }
    }

    [Fact]
    public async Task Three_nodes_replicate_over_mutual_tls_and_fail_over()
    {
        int[] ports = [19101, 19102, 19103];
        var tls = Tls();
        var nodes = Enumerable.Range(0, 3).Select(i => ((MacbethBroker Broker, ClusterNode Node)?)Start(i, ports, tls)).ToArray();
        try
        {
            int[] Alive() => [.. Enumerable.Range(0, 3).Where(i => nodes[i] is not null)];
            async Task<int> LeaderAsync() => int.Parse(await WaitAsync("a leader", () => Alive().Where(i => nodes[i]!.Value.Node.Role == RaftRole.Leader).Select(i => i.ToString()).FirstOrDefault()));

            var first = await LeaderAsync();
            var follower = (first + 1) % 3;
            await WaitAsync("a known leader", () => nodes[follower]!.Value.Node.Leader);

            // MQTT subscribers of a follower get what the leader accepts, at the QoS of the publish.
            await using var mqtt = new MqttServer(nodes[follower]!.Value.Broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
            await mqtt.StartAsync();
            await using var subscriber = new MqttClient();
            await subscriber.ConnectAsync("127.0.0.1", mqtt.LocalPort, "watcher");
            await subscriber.SubscribeAsync("t/#", 2);

            Assert.Equal(0, nodes[first]!.Value.Broker.Publish(Message("one") with { DeliveryQos = 1 }));
            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                var received = await subscriber.Messages.ReadAsync(timeout.Token);
                Assert.Equal(("one", (byte)1), (Encoding.UTF8.GetString(received.Payload), received.Qos));
            }

            var refused = Assert.Throws<NotLeaderException>(() => nodes[follower]!.Value.Broker.Publish(Message("no")));
            Assert.Equal("n" + first, refused.Leader);
            foreach (var i in Alive()) await WaitAsync("replication", () => Texts(nodes[i]!.Value.Broker) is ["one"] ? "ok" : null);

            // Queues, streams, exchanges, partitioned topics, offsets and transactions: all must survive the leader.
            var leader = nodes[first]!.Value.Broker;
            var queue = leader.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "jobs/#")], new QueueOptions { DefaultLeaseDuration = TimeSpan.FromMinutes(10) });
            var stream = leader.CreateStream("audit", [new RoutingRule(ExchangeType.Topic, "jobs/#")]);
            leader.DeclareExchange("ev", ExchangeType.Fanout);
            leader.Bind("ev", "jobs", "x");
            Assert.Equal(1, leader.PublishToExchange("ev", "k", "via-exchange"u8.ToArray()));
            queue.EnqueueWithPriority(new MessageEnvelope("jobs/urgent", "urgent"u8.ToArray(), 1), 9);
            var lease = Assert.Single(queue.Dequeue(1));
            Assert.Equal("urgent", Encoding.UTF8.GetString(lease.Message.Payload.Span));
            stream.Commit("g", 2);

            var orders = leader.CreatePartitionedTopic("orders", 2);
            var stored = orders.Publish(new MessageEnvelope("orders", "a"u8.ToArray(), 1, "k1"), "p1", 1);
            Assert.True(orders.Publish(new MessageEnvelope("orders", "a"u8.ToArray(), 1, "k1"), "p1", 1).Duplicate);
            var member = orders.Join("g", "m1", TimeSpan.FromMinutes(10));
            orders.Commit("g", "m1", member.Generation, stored.Partition, 1);
            var done = leader.BeginTransaction().PublishToTopic("orders", "b"u8.ToArray(), "k1").Commit("tx", 1);
            Assert.Equal(stored.Partition, Assert.Single(done.Partitioned).Partition);
            Assert.Throws<KeyNotFoundException>(() => leader.BeginTransaction().PublishToTopic("missing", "x"u8.ToArray()).Commit());
            Assert.Throws<NotLeaderException>(() => nodes[follower]!.Value.Broker.CreateQueue("other"));
            orders.AddPartitions(3);
            var empty = leader.CreateQueue("empty", [new RoutingRule(ExchangeType.Direct, "nothing")]);
            Assert.Empty(empty.Dequeue(1)); // passes over the log: nothing is left to look at
            var passed = empty.Stats().Cursor;
            await WaitAsync("the empty queue", () => nodes[follower]!.Value.Broker.GetQueue("empty") is { } e && e.Stats().Cursor == passed ? "ok" : null);
            // Long polling on a follower must say so, not look like an empty queue.
            await Assert.ThrowsAsync<NotLeaderException>(() => nodes[follower]!.Value.Broker.GetQueue("empty")!.DequeueAsync(1, TimeSpan.Zero));
            foreach (var i in Alive())
            {
                await WaitAsync("the partitioned topic", () => nodes[i]!.Value.Broker.GetPartitionedTopic("orders") is { } p && p.Lag("g") == 1 ? "ok" : null);
            }

            Assert.Throws<NotLeaderException>(() => nodes[follower]!.Value.Broker.GetPartitionedTopic("orders")!.Join("g", "m2"));
            var before = nodes[first]!.Value.Broker.Log.NextOffset;

            nodes[first]!.Value.Node.Dispose();
            nodes[first]!.Value.Broker.Dispose();
            nodes[first] = null;
            var second = await LeaderAsync();
            var next = nodes[second]!.Value.Broker;
            Assert.Equal(before, next.Publish(Message("two")));

            // The lease taken on the old leader is still good; the queue holds what was not delivered.
            var jobs = next.GetQueue("jobs")!;
            Assert.Equal((1, 1), (jobs.Stats().InFlight, jobs.Dequeue(5).Count));
            Assert.True(jobs.Ack(lease.Token));
            Assert.Equal(2, next.GetStream("audit")!.GetCommitted("g"));
            Assert.Equal(1, next.PublishToExchange("ev", "k", "again"u8.ToArray()));
            var topic = next.GetPartitionedTopic("orders")!;
            Assert.Equal(3, topic.PartitionCount);
            Assert.True(topic.Publish(new MessageEnvelope("orders", "a"u8.ToArray(), 1, "k1"), "p1", 1).Duplicate);
            Assert.True(next.BeginTransaction().PublishToTopic("orders", "b"u8.ToArray(), "k1").Commit("tx", 1).Duplicate);
            Assert.Equal(1, topic.Lag("g"));

            nodes[first] = Start(first, ports, tls); // comes back and rebuilds everything from the log
            var expected = Texts(next);
            await WaitAsync("catching up", () => Texts(nodes[first]!.Value.Broker).SequenceEqual(expected) ? "ok" : null);
            var stats = jobs.Stats();
            await WaitAsync("the queue", () => nodes[first]!.Value.Broker.GetQueue("jobs") is { } q && q.Stats() == stats ? "ok" : null);
            await WaitAsync("the offsets", () => nodes[first]!.Value.Broker.GetPartitionedTopic("orders")?.Lag("g") == 1 ? "ok" : null);
        }
        finally
        {
            foreach (var node in nodes)
            {
                node?.Node.Dispose();
                node?.Broker.Dispose();
            }
        }
    }

    [Fact]
    public async Task With_partition_groups_the_nodes_share_the_leadership_and_lose_nothing()
    {
        int[] ports = [19151, 19152, 19153, 19154];
        int[] first = [0, 1, 2];
        var nodes = new (MacbethBroker Broker, ClusterNode Node)?[4];
        (MacbethBroker, ClusterNode) Open(int i, int[]? join = null)
        {
            // The first three know each other; the fourth joins them.
            var broker = new MacbethBroker(Path.Combine(_root, "n" + i), new BrokerOptions { Replicated = true });
            var node = ClusterNode.Start(broker, new ClusterOptions
            {
                NodeId = "n" + i,
                Listen = "127.0.0.1:" + ports[i],
                Peers = (join ?? first).Where(o => o != i).ToDictionary(o => "n" + o, o => "localhost:" + ports[o]),
                Join = join is not null,
                Token = Token,
                SnapshotEntries = 16,
                PartitionGroups = 3,
            });
            return (broker, node);
        }

        void Stop(int i)
        {
            nodes[i]?.Node.Dispose();
            nodes[i]?.Broker.Dispose();
            nodes[i] = null;
        }

        try
        {
            foreach (var i in first) nodes[i] = Open(i);
            IEnumerable<int> Alive() => Enumerable.Range(0, 4).Where(i => nodes[i] is not null);
            async Task<MacbethBroker> MetaAsync() => await WaitAsync("a leader", () => Alive().Where(i => nodes[i]!.Value.Node.Role == RaftRole.Leader).Select(i => nodes[i]!.Value.Broker).FirstOrDefault());
            var meta = await MetaAsync();
            var topic = meta.CreatePartitionedTopic("orders", 6);

            // A publish goes to the node that leads the partition; any of them may be asked.
            var sent = new List<string>();
            async Task PublishAsync(int from, int count, string prefix)
            {
                for (var m = from; m < from + count; m++)
                {
                    var text = prefix + m;
                    var envelope = new MessageEnvelope("orders", Encoding.UTF8.GetBytes(text), 1, "key" + (m % 12));
                    await WaitAsync("publish " + text, () =>
                    {
                        foreach (var i in Alive())
                        {
                            try
                            {
                                if (nodes[i]!.Value.Broker.GetPartitionedTopic("orders") is not { } t) continue;
                                t.Publish(envelope, "producer", m + 1);
                                return "ok";
                            }
                            catch (Exception ex) when (ex is NotLeaderException or TimeoutException)
                            {
                                // not this node, or an election
                            }
                        }

                        return null;
                    });
                    sent.Add(text);
                }
            }

            List<string> Stored(MacbethBroker broker)
            {
                var t = broker.GetPartitionedTopic("orders");
                return t is null ? [] : [.. Enumerable.Range(0, t.PartitionCount).SelectMany(p => t.Read(p, 0, 10_000)).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span)).Order()];
            }

            Task SameEverywhereAsync() => WaitAsync("the records on every node", () =>
                Alive().All(i => Stored(nodes[i]!.Value.Broker).SequenceEqual(sent.Order())) ? "ok" : null);

            // Three groups, three nodes: each node ends up leading one.
            string Leaders(int node) => string.Join(',', Enumerable.Range(0, 3).Select(p => nodes[node]!.Value.Node.PartitionLeader("orders", p)));
            await WaitAsync("leaders spread", () => Leaders(0).Split(',').Distinct().Count() == 3 && !Leaders(0).StartsWith(',') ? "ok" : null);

            await PublishAsync(0, 60, "a");
            await SameEverywhereAsync();

            // Without a key or a producer, a node takes the message in a partition it leads.
            foreach (var i in Alive())
            {
                var t = nodes[i]!.Value.Broker.GetPartitionedTopic("orders")!;
                // The leadership may still be moving: a refused publish stored nothing and is tried again.
                var placed = await WaitAsync("a partition led by n" + i, () =>
                {
                    try
                    {
                        return t.Publish(new MessageEnvelope("orders", Encoding.UTF8.GetBytes("any" + i), 1));
                    }
                    catch (NotLeaderException)
                    {
                        return null;
                    }
                });
                Assert.Equal("n" + i, nodes[i]!.Value.Node.PartitionLeader("orders", placed.Partition));
                sent.Add("any" + i);
            }

            // A retry of a producer is not stored twice.
            var again = new MessageEnvelope("orders", "a59"u8.ToArray(), 1, "key11");
            var owner = Alive().First(i => nodes[i]!.Value.Node.PartitionLeader("orders", topic.PartitionOf("key11")) == "n" + i);
            Assert.True(nodes[owner]!.Value.Broker.GetPartitionedTopic("orders")!.Publish(again, "producer", 60).Duplicate);

            // Offsets and membership stay with the leader of the cluster.
            meta = await MetaAsync();
            topic = meta.GetPartitionedTopic("orders")!;
            var mine = topic.Join("g", "m1");
            var polled = await WaitAsync("records to poll", () => topic.Poll("g", "m1", mine.Generation, 1000) is { Count: >= 63 } r ? r : null);
            var last = polled.Last(r => r.Partition == mine.Partitions[0]);
            topic.Commit("g", "m1", mine.Generation, last.Partition, last.Record.Offset + 1);
            Assert.Equal(sent.Count - topic.Read(last.Partition, 0, 1000).Count, topic.Lag("g"));

            // A transaction cannot span partitions with different leaders.
            var transaction = meta.BeginTransaction();
            transaction.PublishToTopic("orders", "tx"u8.ToArray(), "k");
            Assert.Throws<NotSupportedException>(() => transaction.Commit());

            // A node away: its groups elect others, and it catches up from the logs or a snapshot.
            Stop(1);
            await PublishAsync(100, 60, "b");
            await SameEverywhereAsync();
            nodes[1] = Open(1);
            await SameEverywhereAsync();

            // A node added to the cluster gets every group, with the records.
            nodes[3] = Open(3, [0, 1, 2]);
            meta = await MetaAsync();
            var admin = Alive().Select(i => nodes[i]!.Value).First(n => n.Broker == meta).Node;
            admin.AddNode("n3", "localhost:" + ports[3]);
            await SameEverywhereAsync();
            await PublishAsync(200, 30, "c");
            await SameEverywhereAsync();

            // All stopped and started again: nothing is lost, nothing doubled.
            foreach (var i in Alive().ToList()) Stop(i);
            foreach (var i in Enumerable.Range(0, 4)) nodes[i] = i == 3 ? Open(3, [0, 1, 2]) : Open(i);
            await SameEverywhereAsync();

            // A removed node leaves every group; the others go on.
            meta = await MetaAsync();
            admin = Alive().Select(i => nodes[i]!.Value).First(n => n.Broker == meta).Node;
            await WaitAsync("removal", () =>
            {
                try
                {
                    admin.RemoveNode("n2");
                    return "ok";
                }
                catch (NotLeaderException)
                {
                    meta = Alive().Where(i => nodes[i]!.Value.Node.Role == RaftRole.Leader).Select(i => nodes[i]!.Value.Broker).FirstOrDefault() ?? meta;
                    admin = Alive().Select(i => nodes[i]!.Value).First(n => n.Broker == meta).Node;
                    return null;
                }
            });
            await WaitAsync("the groups without it", () => Enumerable.Range(0, 3).All(p => nodes[0]!.Value.Node.PartitionLeader("orders", p) is { } l && l != "n2") ? "ok" : null);
            Stop(2);
            await PublishAsync(300, 30, "d");
            await SameEverywhereAsync();
        }
        finally
        {
            foreach (var i in Enumerable.Range(0, 4)) Stop(i);
        }
    }

    [Fact]
    public async Task With_partition_groups_retention_trims_the_partitions_on_every_node()
    {
        int[] ports = [19155, 19156, 19157];
        var options = new BrokerOptions { RetentionMaxAge = TimeSpan.FromDays(7) };
        var nodes = Enumerable.Range(0, 3).Select(i => Start(i, ports, null, 1000, options, groups: 2)).ToArray();
        try
        {
            var meta = await WaitAsync("a leader", () => nodes.Where(n => n.Node.Role == RaftRole.Leader).Select(n => n.Broker).FirstOrDefault());
            meta.CreatePartitionedTopic("orders", 2);
            var old = DateTimeOffset.UtcNow.AddDays(-10).ToUnixTimeMilliseconds();
            foreach (var (time, text) in new[] { (old, "a"), (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), "b") })
            {
                await WaitAsync("publish " + text, () =>
                {
                    foreach (var (broker, _) in nodes)
                    {
                        try
                        {
                            broker.GetPartitionedTopic("orders")!.Publish(new MessageEnvelope("orders", Encoding.UTF8.GetBytes(text), time, "k"));
                            return "ok";
                        }
                        catch (Exception ex) when (ex is NotLeaderException or NullReferenceException)
                        {
                            // another node leads, or this one has not got the topic yet
                        }
                    }

                    return null;
                });
            }

            // Each node trims the groups it leads, as the server does from time to time.
            var partition = meta.GetPartitionedTopic("orders")!.PartitionOf("k");
            await WaitAsync("the trim", () =>
            {
                foreach (var (broker, _) in nodes) broker.ApplyRetention();
                return nodes.All(n => n.Broker.GetPartitionedTopic("orders") is { } t
                    && t.Read(partition, 0, 10).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span)).SequenceEqual(["b"])) ? "ok" : null;
            });

            // The number of groups decides where the records are: it cannot change.
            nodes[0].Node.Dispose();
            nodes[0].Broker.Dispose();
            using var reopened = new MacbethBroker(Path.Combine(_root, "n0"), options with { Replicated = true });
            Assert.Throws<InvalidOperationException>(() => ClusterNode.Start(reopened, new ClusterOptions
            {
                NodeId = "n0", Listen = "127.0.0.1:" + ports[0], Peers = new Dictionary<string, string>(), Token = Token, PartitionGroups = 3,
            }));
        }
        finally
        {
            foreach (var (broker, node) in nodes)
            {
                node.Dispose();
                broker.Dispose();
            }
        }
    }

    [Fact]
    public async Task With_snapshots_a_wiped_node_and_a_restarted_cluster_get_the_whole_state_back()
    {
        int[] ports = [19121, 19122, 19123];
        // Each node has its own list of permissions.
        static BrokerOptions WithAcl() => new() { Acl = new TopicAcl() };
        var nodes = Enumerable.Range(0, 3).Select(i => ((MacbethBroker Broker, ClusterNode Node)?)Start(i, ports, null, 8, WithAcl())).ToArray();
        void Stop(int i)
        {
            nodes[i]?.Node.Dispose();
            nodes[i]?.Broker.Dispose();
            nodes[i] = null;
        }

        try
        {
            async Task<int> LeaderAsync() => int.Parse(await WaitAsync("a leader", () => Enumerable.Range(0, 3)
                .Where(i => nodes[i]?.Node.Role == RaftRole.Leader).Select(i => i.ToString()).FirstOrDefault()));
            string Raft(int i, string file) => Path.Combine(_root, "n" + i, "raft", file);

            var first = await LeaderAsync();
            var leader = nodes[first]!.Value.Broker;
            leader.AddAclRule(new AclRule("u", AclAction.Publish, "secret/#", false));
            leader.AddAclRule(new AclRule("u", AclAction.Publish, "gone/#", false));
            Assert.True(leader.RemoveAclRules("u", AclAction.Publish, "gone/#"));
            Assert.False(leader.RemoveAclRules("u", AclAction.Publish, "never/#"));
            Assert.Throws<NotLeaderException>(() => nodes[(first + 1) % 3]!.Value.Broker.AddAclRule(new AclRule("u", AclAction.Publish, "x", true)));
            var queue = leader.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "jobs/#")],
                new QueueOptions { DefaultLeaseDuration = TimeSpan.FromMinutes(10), MaxDeliveries = 1 });
            var stream = leader.CreateStream("audit", [new RoutingRule(ExchangeType.Topic, "jobs/#")]);
            leader.DeclareExchange("ev", ExchangeType.Fanout);
            leader.Bind("ev", "jobs", "x");
            leader.PublishToExchange("ev", "k", "via-exchange"u8.ToArray());
            queue.EnqueueWithPriority(new MessageEnvelope("jobs/urgent", "urgent"u8.ToArray(), 1), 9);
            queue.EnqueueWithPriority(new MessageEnvelope("jobs/poison", "poison"u8.ToArray(), 1), 8);
            var lease = Assert.Single(queue.Dequeue(1));
            var poison = Assert.Single(queue.Dequeue(1));
            Assert.True(queue.Nack(poison.Token)); // one attempt only: it goes to the dead letters
            stream.Commit("g", 2);
            var orders = leader.CreatePartitionedTopic("orders", 2);
            var stored = orders.Publish(new MessageEnvelope("orders", "a"u8.ToArray(), 1, "k1"), "p1", 1);
            var member = orders.Join("g", "m1", TimeSpan.FromMinutes(10));
            orders.Commit("g", "m1", member.Generation, stored.Partition, 1);
            leader.BeginTransaction().PublishToTopic("orders", "b"u8.ToArray(), "k1").Commit("tx", 1);

            // The leader drops the head of its log once it has saved its state.
            for (var i = 0; i < 40; i++) leader.Publish(Message("m" + i));
            await WaitAsync("a snapshot", () => File.Exists(Raft(first, "raft.snapshot")) ? "ok" : null);

            // A node loses everything: the entries it needs are gone, so the leader sends it the state.
            var wiped = (first + 1) % 3;
            Stop(wiped);
            Directory.Delete(Path.Combine(_root, "n" + wiped), recursive: true);
            orders.AddPartitions(3);
            for (var i = 0; i < 1300; i++) leader.Publish(Message("n" + i));
            orders.Publish(new MessageEnvelope("orders", "c"u8.ToArray(), 1, "k2"), "p2", 7);
            var stats = queue.Stats();
            var texts = leader.Log.Read(0, 5000).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span)).ToList();
            var lag = orders.Lag("g");
            nodes[wiped] = Start(wiped, ports, null, 8, WithAcl());

            void SameState(MacbethBroker broker)
            {
                Assert.Equal(new AclRule("u", AclAction.Publish, "secret/#", false), Assert.Single(broker.Acl!.List()));
                Assert.Equal(texts, broker.Log.Read(0, 5000).Select(r => Encoding.UTF8.GetString(r.Envelope.Payload.Span)));
                var jobs = broker.GetQueue("jobs")!;
                Assert.Equal(stats, jobs.Stats());
                Assert.Equal("poison", Encoding.UTF8.GetString(Assert.Single(broker.ReadDeadLetters("jobs", 0, 10)).Envelope.Payload.Span));
                Assert.Equal(2, broker.GetStream("audit")!.GetCommitted("g"));
                var topic = broker.GetPartitionedTopic("orders")!;
                Assert.Equal((3, lag), (topic.PartitionCount, topic.Lag("g")));
            }

            string? Caught(MacbethBroker broker)
            {
                try
                {
                    SameState(broker);
                    return "ok";
                }
                catch (Exception ex) when (ex is Xunit.Sdk.XunitException or ObjectDisposedException or ArgumentException or KeyNotFoundException or NullReferenceException or InvalidOperationException or IOException)
                {
                    return null; // still arriving
                }
            }

            await WaitAsync("the wiped node", () => Caught(nodes[wiped]!.Value.Broker));
            Assert.True(File.Exists(Raft(wiped, "raft.snapshot")));
            using (var log = new StreamReader(new FileStream(Raft(wiped, "raft.log"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite)))
            {
                Assert.StartsWith("B ", log.ReadLine());
            }

            // The whole cluster restarts: each node has its logs up to its snapshot and replays the rest.
            for (var i = 0; i < 3; i++) Stop(i);
            for (var i = 0; i < 3; i++) nodes[i] = Start(i, ports, null, 8, WithAcl());
            var second = await LeaderAsync();
            var next = nodes[second]!.Value.Broker;
            next.Publish(Message("after"));
            texts.Add("after");
            foreach (var i in Enumerable.Range(0, 3)) await WaitAsync("node " + i, () => Caught(nodes[i]!.Value.Broker));

            // What was taken before is still good on whoever leads now.
            Assert.True(next.GetQueue("jobs")!.Ack(lease.Token));
            var again = next.GetPartitionedTopic("orders")!;
            Assert.True(again.Publish(new MessageEnvelope("orders", "a"u8.ToArray(), 1, "k1"), "p1", 1).Duplicate);
            Assert.True(again.Publish(new MessageEnvelope("orders", "c"u8.ToArray(), 1, "k2"), "p2", 7).Duplicate);
            Assert.True(next.BeginTransaction().PublishToTopic("orders", "b"u8.ToArray(), "k1").Commit("tx", 1).Duplicate);
            Assert.Equal(1, next.PublishToExchange("ev", "k", "again"u8.ToArray()));
        }
        finally
        {
            for (var i = 0; i < 3; i++) Stop(i);
        }
    }

    [Fact]
    public async Task Members_are_added_and_removed_while_the_cluster_runs()
    {
        int[] ports = [19141, 19142, 19143, 19144, 19145];
        int[] original = [0, 1, 2];
        var tls = Tls();
        var nodes = new (MacbethBroker Broker, ClusterNode Node)?[5];
        void Stop(int i)
        {
            nodes[i]?.Node.Dispose();
            nodes[i]?.Broker.Dispose();
            nodes[i] = null;
        }

        foreach (var i in original) nodes[i] = Start(i, ports[..3], tls, 8);

        Task<string> LeaderAsync() => WaitAsync("a leader", () => Enumerable.Range(0, 5)
            .Where(i => nodes[i]?.Node.Role == RaftRole.Leader).Select(i => i.ToString()).FirstOrDefault());
        string[] Names(params int[] ids) => [.. ids.Order().Select(i => "n" + i)];
        try
        {
            var first = int.Parse(await LeaderAsync());
            var leader = nodes[first]!.Value;
            var expected = new List<string>();
            void Publish(MacbethBroker broker, string text)
            {
                broker.Publish(Message(text));
                expected.Add(text);
            }

            for (var i = 0; i < 30; i++) Publish(leader.Broker, "m" + i);
            Assert.Throws<NotLeaderException>(() => nodes[(first + 1) % 3]!.Value.Node.RemoveNode("n0"));
            Assert.Throws<InvalidOperationException>(() => leader.Node.AddNode("n0", "localhost:19141"));
            Assert.Throws<ArgumentException>(() => leader.Node.AddNode("n9", "no-port"));
            Assert.Throws<TimeoutException>(() => leader.Node.AddNode("n3", "localhost:19144", TimeSpan.FromSeconds(1))); // nothing listens there

            // Two nodes join, and get the state by snapshot.
            nodes[3] = Start(3, ports, tls, 8, peers: original);
            leader.Node.AddNode("n3", "localhost:19144");
            nodes[4] = Start(4, ports, tls, 8, peers: [0, 1, 2, 3]);
            leader.Node.AddNode("n4", "localhost:19145");
            Publish(leader.Broker, "five");
            foreach (var i in new[] { 0, 1, 2, 3, 4 })
            {
                await WaitAsync("node " + i, () => Texts(nodes[i]!.Value.Broker).SequenceEqual(expected)
                    && nodes[i]!.Value.Node.Members.SequenceEqual(Names(0, 1, 2, 3, 4)) ? "ok" : null);
            }

            // Five voters: two may stop.
            var others = original.Where(i => i != first).ToArray();
            Stop(others[0]);
            Stop(others[1]);
            Publish(leader.Broker, "with two down");

            // They are removed, and then the leader itself.
            leader.Node.RemoveNode("n" + others[0]);
            leader.Node.RemoveNode("n" + others[1]);
            leader.Node.RemoveNode("n" + first);
            Stop(first);
            var second = int.Parse(await LeaderAsync());
            Assert.Contains(second, new[] { 3, 4 });
            Assert.Equal(Names(3, 4), nodes[second]!.Value.Node.Members);
            Publish(nodes[second]!.Value.Broker, "new cluster");

            // The members and their addresses survive a restart: the flags of n3 still list only the old nodes.
            Stop(3);
            Stop(4);
            nodes[3] = Start(3, ports, tls, 8, peers: original);
            nodes[4] = Start(4, ports, tls, 8, peers: [0, 1, 2, 3]);
            var third = int.Parse(await LeaderAsync());
            Publish(nodes[third]!.Value.Broker, "after restart");
            foreach (var i in new[] { 3, 4 })
            {
                await WaitAsync("node " + i, () => Texts(nodes[i]!.Value.Broker).SequenceEqual(expected)
                    && nodes[i]!.Value.Node.Members.SequenceEqual(Names(3, 4)) ? "ok" : null);
            }
        }
        finally
        {
            for (var i = 0; i < 5; i++) Stop(i);
        }
    }

    [Fact]
    public async Task Retention_by_age_trims_every_node_alike_also_one_that_joins_without_data()
    {
        int[] ports = [19131, 19132, 19133];
        var options = new BrokerOptions
        {
            RetentionMaxAge = TimeSpan.FromDays(7),
            LogOptions = new Macbeth.Storage.Log.PartitionLogOptions { SegmentMaxAge = TimeSpan.FromDays(1) },
        };
        var nodes = Enumerable.Range(0, 3).Select(i => ((MacbethBroker Broker, ClusterNode Node)?)Start(i, ports, null, 1000, options)).ToArray();
        void Stop(int i)
        {
            nodes[i]?.Node.Dispose();
            nodes[i]?.Broker.Dispose();
            nodes[i] = null;
        }

        try
        {
            var first = int.Parse(await WaitAsync("a leader", () => Enumerable.Range(0, 3)
                .Where(i => nodes[i]!.Value.Node.Role == RaftRole.Leader).Select(i => i.ToString()).FirstOrDefault()));
            var leader = nodes[first]!.Value.Broker;
            var queue = leader.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "t/#")]);
            long DaysAgo(int days) => DateTimeOffset.UtcNow.AddDays(-days).ToUnixTimeMilliseconds();
            foreach (var (days, text) in new[] { (10, "a"), (9, "b"), (0, "c") })
            {
                leader.Publish(Message(text) with { TimestampMs = DaysAgo(days) });
            }

            Assert.Equal(1, leader.ApplyRetention()); // one log to trim
            string? Trimmed(int i) => nodes[i]!.Value.Broker is var b && b.Log.EarliestOffset == 2 && Texts(b) is ["c"]
                && b.GetQueue("jobs")?.Stats().Watermark == 2 ? "ok" : null;
            foreach (var i in Enumerable.Range(0, 3)) await WaitAsync("the trim on node " + i, () => Trimmed(i));
            // A trim is followed by a snapshot, and the old segments go.
            foreach (var i in Enumerable.Range(0, 3))
            {
                await WaitAsync("the files of node " + i, () => Directory.GetFiles(Path.Combine(_root, "n" + i, "log"), "*.log").Length == 1 ? "ok" : null);
            }

            var wiped = (first + 1) % 3;
            Stop(wiped);
            Directory.Delete(Path.Combine(_root, "n" + wiped), recursive: true);
            leader.Publish(Message("d"));
            nodes[wiped] = Start(wiped, ports, null, 1000, options);
            await WaitAsync("the new node", () => nodes[wiped]!.Value.Broker is var b && Texts(b) is ["c", "d"] && b.Log.EarliestOffset == 2
                && b.GetQueue("jobs") is not null ? "ok" : null);

            // And a restart replays to the same place.
            for (var i = 0; i < 3; i++) Stop(i);
            for (var i = 0; i < 3; i++) nodes[i] = Start(i, ports, null, 1000, options);
            await WaitAsync("a leader again", () => Enumerable.Range(0, 3).Any(i => nodes[i]!.Value.Node.Role == RaftRole.Leader) ? "ok" : null);
            foreach (var i in Enumerable.Range(0, 3))
            {
                await WaitAsync("node " + i, () => Texts(nodes[i]!.Value.Broker) is ["c", "d"] ? "ok" : null);
            }
        }
        finally
        {
            for (var i = 0; i < 3; i++) Stop(i);
        }
    }

    [Fact]
    public void A_cluster_without_tls_is_limited_to_this_machine_and_needs_a_token_and_an_empty_log()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "n"), new BrokerOptions { Replicated = true });
        var options = new ClusterOptions { NodeId = "a", Listen = "127.0.0.1:19104", Peers = new Dictionary<string, string> { ["b"] = "192.0.2.1:7000" }, Token = Token };
        Assert.Throws<ArgumentException>(() => ClusterNode.Start(broker, options));
        Assert.Throws<ArgumentException>(() => ClusterNode.Start(broker, options with { Peers = new Dictionary<string, string>(), Token = "short" }));
        broker.Publish(Message("already here"));
        Assert.Throws<InvalidOperationException>(() => ClusterNode.Start(broker, options with { Peers = new Dictionary<string, string>() }));
    }

    /// <summary>One .NET node and two Rust servers in the same cluster: same wire format, same offsets.</summary>
    [Fact]
    public async Task A_mixed_cluster_shares_the_partition_groups()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe)) return; // build it first: cargo build -p macbeth-server

        int[] raft = [19161, 19162, 19163];
        int[] line = [0, 19164, 19165];
        var servers = new Process?[3];
        Process Server(int i)
        {
            var peers = string.Join(' ', new[] { 0, 1, 2 }.Where(o => o != i).Select(o => $"--cluster-peer n{o}=127.0.0.1:{raft[o]}"));
            var start = new ProcessStartInfo(exe, $"--data \"{Path.Combine(_root, "r" + i)}\" --port {line[i]} --mqtt-port 0 --cluster-id n{i} --cluster-listen 127.0.0.1:{raft[i]} --cluster-snapshot-entries 8 --cluster-partition-groups 3 --cluster-election-ms 3000 {peers}")
            { UseShellExecute = false, CreateNoWindow = true };
            start.Environment["MACBETH_CLUSTER_TOKEN"] = Token;
            return Process.Start(start)!;
        }

        // One request on a connection of its own; null when the server cannot be reached.
        async Task<List<string>?> AskAsync(int i, string request)
        {
            try
            {
                using var tcp = new System.Net.Sockets.TcpClient();
                await tcp.ConnectAsync("127.0.0.1", line[i]);
                using var stream = tcp.GetStream();
                stream.ReadTimeout = 8000;
                await stream.WriteAsync(Encoding.UTF8.GetBytes(request + "\n"));
                var reader = new StreamReader(stream);
                using var timeout = new CancellationTokenSource(8000);
                var reply = await reader.ReadLineAsync(timeout.Token);
                return reply is null ? null : [reply];
            }
            catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException)
            {
                return null;
            }
        }

        using var broker = new MacbethBroker(Path.Combine(_root, "dotnet"), new BrokerOptions { Replicated = true });
        ClusterNode Open() => ClusterNode.Start(broker, new ClusterOptions
        {
            ElectionTimeout = TimeSpan.FromSeconds(3),
            NodeId = "n0",
            Listen = "127.0.0.1:" + raft[0],
            Peers = new Dictionary<string, string> { ["n1"] = "127.0.0.1:" + raft[1], ["n2"] = "127.0.0.1:" + raft[2] },
            Token = Token,
            SnapshotEntries = 8,
            PartitionGroups = 3,
        });
        using var node = Open();
        try
        {
            foreach (var i in new[] { 1, 2 }) servers[i] = Server(i);

            // Whichever leads the cluster creates the topic.
            var clock = Stopwatch.StartNew();
            while (broker.GetPartitionedTopic("orders") is null)
            {
                Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), "the topic was not created");
                try
                {
                    if (node.Role == RaftRole.Leader) broker.CreatePartitionedTopic("orders", 6);
                    else foreach (var i in new[] { 1, 2 }) await AskAsync(i, "PCREATE orders 6");
                }
                catch (Exception ex) when (ex is NotLeaderException or TimeoutException) { }

                await Task.Delay(100);
            }

            var sent = 0;
            async Task PublishAsync(int count, int[] rust)
            {
                for (var m = 0; m < count; m++)
                {
                    var key = "key" + (sent % 12);
                    var clockOne = Stopwatch.StartNew();
                    while (true)
                    {
                        Assert.True(clockOne.Elapsed < TimeSpan.FromSeconds(30), "no node took the publish");
                        try
                        {
                            broker.GetPartitionedTopic("orders")!.Publish(new MessageEnvelope("orders", "hi"u8.ToArray(), 1, key), "producer", sent + 1);
                            break;
                        }
                        catch (Exception ex) when (ex is NotLeaderException or TimeoutException) { }

                        var taken = false;
                        foreach (var i in rust)
                        {
                            if (await AskAsync(i, $"PPUB orders {Convert.ToBase64String(Encoding.UTF8.GetBytes(key))} aGk= producer {sent + 1}") is [var reply] && reply.StartsWith("OK ", StringComparison.Ordinal))
                            {
                                taken = true;
                                break;
                            }
                        }

                        if (taken) break;
                        await Task.Delay(50);
                    }

                    sent++;
                }
            }

            int Stored() => Enumerable.Range(0, 6).Sum(p => broker.GetPartitionedTopic("orders")!.Read(p, 0, 10_000).Count);
            async Task EverywhereAsync(int[] rust)
            {
                await WaitAsync("the records on the .NET node", () => Stored() == sent ? "ok" : null);
                foreach (var i in rust)
                {
                    var clockOne = Stopwatch.StartNew();
                    while (await AskAsync(i, "PLAG orders nobody") is not [var lag] || lag != $"OK {sent}")
                    {
                        Assert.True(clockOne.Elapsed < TimeSpan.FromSeconds(30), "a Rust node does not have the records");
                        await Task.Delay(100);
                    }
                }
            }

            // Three groups over three nodes: both implementations lead some.
            await WaitAsync("leaders spread", () =>
            {
                var leaders = Enumerable.Range(0, 3).Select(p => node.PartitionLeader("orders", p)).ToList();
                return leaders.Distinct().Count() == 3 && !leaders.Contains(null) ? "ok" : null;
            });
            await PublishAsync(60, [1, 2]);
            await EverywhereAsync([1, 2]);

            // A Rust node away and back: it is filled from the logs or snapshots of groups led by either implementation.
            servers[1]!.Kill();
            servers[1]!.WaitForExit();
            await PublishAsync(60, [2]);
            await EverywhereAsync([2]);
            servers[1] = Server(1);
            await EverywhereAsync([1, 2]);
        }
        finally
        {
            foreach (var server in servers)
            {
                if (server is null) continue;
                server.Kill();
                server.WaitForExit();
            }
        }
    }

    [Fact]
    public async Task A_mixed_cluster_of_dotnet_and_rust_nodes_works_and_fails_over()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe)) return; // build it first: cargo build -p macbeth-server

        int[] raft = [19111, 19112, 19113, 19116];
        int[] line = [0, 19114, 19115, 19117];
        var servers = new List<Process>();
        Process Server(int i, string flags = "")
        {
            var peers = string.Join(' ', new[] { 0, 1, 2 }.Where(o => o != i).Select(o => $"--cluster-peer n{o}=127.0.0.1:{raft[o]}"));
            var start = new ProcessStartInfo(exe, $"--data \"{Path.Combine(_root, "r" + i)}\" --port {line[i]} --mqtt-port 0 --cluster-id n{i} --cluster-listen 127.0.0.1:{raft[i]} --cluster-snapshot-entries 8 {peers}{flags}")
            { UseShellExecute = false, CreateNoWindow = true };
            start.Environment["MACBETH_CLUSTER_TOKEN"] = Token;
            return Process.Start(start)!;
        }

        foreach (var i in new[] { 1, 2 }) servers.Add(Server(i));

        using var broker = new MacbethBroker(Path.Combine(_root, "dotnet"), new BrokerOptions { Replicated = true });
        using var node = ClusterNode.Start(broker, new ClusterOptions
        {
            NodeId = "n0",
            Listen = "127.0.0.1:" + raft[0],
            Peers = new Dictionary<string, string> { ["n1"] = "127.0.0.1:" + raft[1], ["n2"] = "127.0.0.1:" + raft[2] },
            Token = Token,
            SnapshotEntries = 8,
        });
        try
        {
            var clients = new Dictionary<int, MacbethRustClient>();
            foreach (var i in new[] { 1, 2 })
            {
                for (var attempt = 0; !clients.ContainsKey(i); attempt++)
                {
                    try { clients[i] = await MacbethRustClient.ConnectAsync("127.0.0.1", line[i]); }
                    catch (SocketException) when (attempt < 100) { await Task.Delay(100); }
                }
            }

            // Publishes on whichever node leads, trying again while an election runs.
            async Task<long> PublishAsync(string text, int[] rust)
            {
                var clock = Stopwatch.StartNew();
                while (true)
                {
                    try
                    {
                        if (node.Role == RaftRole.Leader) return broker.Publish(Message(text));
                        foreach (var i in rust)
                        {
                            try { return await clients[i].PublishAsync("t/x", Encoding.UTF8.GetBytes(text)); }
                            catch (InvalidOperationException) { } // not the leader
                        }
                    }
                    catch (NotLeaderException) { }

                    Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), "no leader accepted the publish");
                    await Task.Delay(100);
                }
            }

            // Partitioned topics and transactions mean the same on both: create on whoever leads, read everywhere.
            async Task<T> OnLeaderAsync<T>(Func<T> dotnet, Func<MacbethRustClient, Task<T>> rust, int[] ids)
            {
                var clock = Stopwatch.StartNew();
                while (true)
                {
                    try
                    {
                        if (node.Role == RaftRole.Leader) return dotnet();
                        foreach (var i in ids)
                        {
                            try { return await rust(clients[i]); }
                            catch (InvalidOperationException) { } // not the leader
                        }
                    }
                    catch (NotLeaderException) { }

                    Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), "no leader accepted the command");
                    await Task.Delay(100);
                }
            }

            await OnLeaderAsync(() => { broker.CreatePartitionedTopic("orders", 2); return true; },
                async c => { await c.CreatePartitionedTopicAsync("orders", 2); return true; }, [1, 2]);
            await OnLeaderAsync(() => broker.BeginTransaction().PublishToTopic("orders", "t"u8.ToArray(), "k1").Commit("tx", 1).Duplicate,
                async c => (await c.CommitTransactionAsync(new RustTransaction().PublishToTopic("orders", "t"u8.ToArray(), "k1"), "tx", 1)).Duplicate, [1, 2]);
            await WaitAsync("the topic on the .NET node", () => broker.GetPartitionedTopic("orders")?.Lag("nobody") == 1 ? "ok" : null);

            Assert.Equal(0, await PublishAsync("one", [1, 2]));
            await WaitAsync("the .NET node", () => Texts(broker) is ["one"] ? "ok" : null);
            foreach (var i in new[] { 1, 2 })
            {
                await WaitAsync("a Rust node", () => clients[i].ReadAsync(0, 10).GetAwaiter().GetResult().Count == 1 ? "ok" : null);
            }

            // Whoever leads drops the head of its log; a node that lost its data gets the state, from either kind of node.
            for (var i = 0; i < 30; i++) await PublishAsync("m" + i, [1, 2]);
            var texts = new List<string> { "one" };
            texts.AddRange(Enumerable.Range(0, 30).Select(i => "m" + i));
            servers[1].Kill(entireProcessTree: true);
            servers[1].WaitForExit();
            await clients[2].DisposeAsync();
            // A Rust server keeps its files beside the data path: r2, r2.raft, r2.partitioned, ...
            foreach (var path in Directory.EnumerateFileSystemEntries(_root, "r2*").ToList())
            {
                if (Directory.Exists(path)) Directory.Delete(path, recursive: true);
                else File.Delete(path);
            }
            for (var i = 0; i < 30; i++)
            {
                await PublishAsync("w" + i, [1]);
                texts.Add("w" + i);
            }

            servers[1].Dispose();
            servers[1] = Server(2);
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    clients[2] = await MacbethRustClient.ConnectAsync("127.0.0.1", line[2]);
                    break;
                }
                catch (SocketException) when (attempt < 100) { await Task.Delay(100); }
            }

            await WaitAsync("the wiped Rust node", () => clients[2].ReadAsync(0, 100).GetAwaiter().GetResult().Count == texts.Count ? "ok" : null);
            await WaitAsync("its snapshot", () => File.Exists(Path.Combine(_root, "r2.raft", "raft.snapshot")) ? "ok" : null);
            await WaitAsync("the .NET node", () => Texts(broker).SequenceEqual(texts) ? "ok" : null);

            // Whoever leads, losing one of the three nodes leaves a majority.
            servers[0].Kill(entireProcessTree: true);
            servers[0].WaitForExit();
            Assert.True(await OnLeaderAsync(() => broker.BeginTransaction().PublishToTopic("orders", "t"u8.ToArray(), "k1").Commit("tx", 1).Duplicate,
                async c => (await c.CommitTransactionAsync(new RustTransaction().PublishToTopic("orders", "t"u8.ToArray(), "k1"), "tx", 1)).Duplicate, [2]));
            Assert.Equal(texts.Count, await PublishAsync("two", [2]));
            texts.Add("two");
            await WaitAsync("the .NET node", () => Texts(broker).SequenceEqual(texts) ? "ok" : null);
            await WaitAsync("the Rust node", () => clients[2].ReadAsync(0, 100).GetAwaiter().GetResult().Count == texts.Count ? "ok" : null);

            // Membership changes work across the two: a new Rust node joins and the dead one is removed, whoever leads.
            servers.Add(Server(3, " --cluster-join"));
            async Task<string> LineAsync(int i, string command)
            {
                using var tcp = new TcpClient();
                for (var attempt = 0; ; attempt++)
                {
                    try
                    {
                        await tcp.ConnectAsync("127.0.0.1", line[i]);
                        break;
                    }
                    catch (SocketException) when (attempt < 100) { await Task.Delay(100); }
                }

                var stream = tcp.GetStream();
                await stream.WriteAsync(Encoding.UTF8.GetBytes(command + "\n"));
                using var reader = new StreamReader(stream);
                return await reader.ReadLineAsync() ?? "";
            }

            await LineAsync(3, "PING");
            async Task ChangeAsync(Action dotnet, string command)
            {
                var clock = Stopwatch.StartNew();
                while (true)
                {
                    if (node.Role == RaftRole.Leader)
                    {
                        try
                        {
                            dotnet();
                            return;
                        }
                        catch (NotLeaderException) { }
                    }
                    else if (await LineAsync(2, command) == "OK")
                    {
                        return;
                    }

                    Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), "the change was not accepted: " + command);
                    await Task.Delay(100);
                }
            }

            await ChangeAsync(() => node.AddNode("n3", "127.0.0.1:" + raft[3]), $"CLUSTER ADD n3 127.0.0.1:{raft[3]}");
            await ChangeAsync(() => node.RemoveNode("n1"), "CLUSTER REMOVE n1");
            Assert.Equal(texts.Count, await PublishAsync("three", [2]));
            texts.Add("three");
            foreach (var i in new[] { 2, 3 })
            {
                await WaitAsync("the members of node " + i, () => LineAsync(i, "CLUSTER MEMBERS").GetAwaiter().GetResult() == "OK n0,n2,n3" ? "ok" : null);
            }

            Assert.Equal(["n0", "n2", "n3"], node.Members);
            await using var fourth = await MacbethRustClient.ConnectAsync("127.0.0.1", line[3]);
            await WaitAsync("the new node", () => fourth.ReadAsync(0, 100).GetAwaiter().GetResult().Count == texts.Count ? "ok" : null);
            foreach (var client in clients.Values) await client.DisposeAsync();
        }
        finally
        {
            foreach (var server in servers)
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
                server.Dispose();
            }
        }
    }
}
