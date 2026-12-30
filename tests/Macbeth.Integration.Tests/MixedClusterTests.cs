using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using Macbeth.Protocol.Amqp;
using Macbeth.Protocol.Line;
using RabbitMQ.Client;
using ExchangeType = Macbeth.Delivery.ExchangeType;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

/// <summary>Queues, exchanges and streams in a cluster of one portable .NET node and two Rust servers.</summary>
public sealed class MixedClusterTests : IAsyncLifetime
{
    private const string Token = "cluster-token-0123456789";
    private static readonly int[] Raft = [19911, 19912, 19913];
    private static readonly int[] Line = [0, 19914, 19915];

    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-mixed", Guid.NewGuid().ToString("N"));
    private readonly string _exe = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug", "macbeth-server.exe"));
    private readonly Process?[] _servers = new Process?[3];
    private readonly MacbethRustClient?[] _clients = new MacbethRustClient?[3];
    private MacbethBroker? _broker;
    private ClusterNode? _node;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        StopDotnet();
        foreach (var i in new[] { 1, 2 }) await StopRustAsync(i);
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private void StartDotnet()
    {
        _broker = new MacbethBroker(Path.Combine(_root, "dotnet"), new BrokerOptions { Replicated = true, Portable = true });
        _node = ClusterNode.Start(_broker, new ClusterOptions
        {
            NodeId = "n0",
            Listen = "127.0.0.1:" + Raft[0],
            Peers = new Dictionary<string, string> { ["n1"] = "127.0.0.1:" + Raft[1], ["n2"] = "127.0.0.1:" + Raft[2] },
            Token = Token,
            SnapshotEntries = 8,
        });
    }

    private void StopDotnet()
    {
        _node?.Dispose();
        _broker?.Dispose();
        (_node, _broker) = (null, null);
    }

    private async Task StartRustAsync(int i)
    {
        var peers = string.Join(' ', new[] { 0, 1, 2 }.Where(o => o != i).Select(o => $"--cluster-peer n{o}=127.0.0.1:{Raft[o]}"));
        var start = new ProcessStartInfo(_exe, $"--data \"{Path.Combine(_root, "r" + i)}\" --port {Line[i]} --mqtt-port 0 --amqp-port {19920 + i} --cluster-id n{i} --cluster-listen 127.0.0.1:{Raft[i]} --cluster-snapshot-entries 8 {peers}")
        { UseShellExecute = false, CreateNoWindow = true };
        start.Environment["MACBETH_CLUSTER_TOKEN"] = Token;
        _servers[i] = Process.Start(start)!;
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                _clients[i] = await MacbethRustClient.ConnectAsync("127.0.0.1", Line[i]);
                return;
            }
            catch (SocketException) when (attempt < 100) { await Task.Delay(100); }
        }
    }

    private async Task StopRustAsync(int i)
    {
        if (_clients[i] is { } client) await client.DisposeAsync();
        if (_servers[i] is { } server)
        {
            if (!server.HasExited) server.Kill(entireProcessTree: true);
            server.WaitForExit();
            server.Dispose();
        }

        (_clients[i], _servers[i]) = (null, null);
    }

    private void Wipe(string name)
    {
        foreach (var path in Directory.EnumerateFileSystemEntries(_root, name + "*").ToList())
        {
            if (Directory.Exists(path)) Directory.Delete(path, recursive: true);
            else File.Delete(path);
        }
    }

    private static async Task WaitAsync(string what, Func<Task<bool>> check)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            try { if (await check()) return; }
            catch (Exception e) when (e is InvalidOperationException or KeyNotFoundException or NotLeaderException) { }
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), "timed out: " + what);
            await Task.Delay(100);
        }
    }

    /// <summary>The Rust node that leads, or 0 when none does. Asking is a command only the leader takes.</summary>
    private async Task<int> RustLeaderAsync()
    {
        foreach (var i in new[] { 1, 2 })
        {
            if (_clients[i] is not { } client) continue;
            try
            {
                await client.DeclareExchangeAsync("probe", "fanout");
                return i;
            }
            catch (InvalidOperationException) { }
        }

        return 0;
    }

    /// <summary>Restarts whoever leads until the wanted implementation does.</summary>
    private async Task<int> LeadWithAsync(bool dotnet)
    {
        for (var round = 0; round < 40; round++)
        {
            var rust = 0;
            await WaitAsync("a leader", async () => _node!.Role == RaftRole.Leader || (rust = await RustLeaderAsync()) > 0);
            var isDotnet = _node!.Role == RaftRole.Leader;
            if (isDotnet == dotnet) return rust;
            if (isDotnet)
            {
                StopDotnet();
                await WaitAsync("a Rust leader", async () => await RustLeaderAsync() > 0);
                StartDotnet();
            }
            else
            {
                await StopRustAsync(rust);
                await WaitAsync("another leader", async () => _node!.Role == RaftRole.Leader || await RustLeaderAsync() > 0);
                await StartRustAsync(rust);
            }
        }

        throw new InvalidOperationException("the wanted leader was never elected");
    }

    private static string Text(MessageEnvelope e) => Encoding.UTF8.GetString(e.Payload.Span);

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static MessageEnvelope Message(string topic, string text) => new(topic, Bytes(text), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    private bool Has(string queue, int ready, int leased) =>
        _broker!.GetQueue(queue)?.Stats() is { } s && s.Ready == ready && s.InFlight == leased;

    [Fact]
    public async Task Queues_exchanges_and_streams_work_whoever_leads()
    {
        if (!File.Exists(_exe)) return; // build it first: cargo build -p macbeth-server

        await StartRustAsync(1);
        await StartRustAsync(2);
        StartDotnet();

        // ---- the .NET node leads and uses the .NET API ----
        await LeadWithAsync(dotnet: true);
        _broker!.CreateQueue("net", [new RoutingRule(ExchangeType.Topic, "n/#")], new QueueOptions { MaxDeliveries = 2 });
        _broker.CreateQueue("bound", [new RoutingRule(ExchangeType.Direct, "")]);
        _broker.DeclareExchange("ex", ExchangeType.Topic);
        _broker.Bind("ex", "bound", "a/+");
        _broker.Publish(Message("n/x", "one"));
        _broker.Publish(Message("n/x", "two"));
        _broker.Publish(Message("other", "not for the queue"));
        _broker.GetQueue("net")!.EnqueueWithPriority(Message("direct", "urgent"), 9);
        Assert.Equal(1, _broker.PublishToExchange("ex", "a/b", Bytes("through")));
        var first = Assert.Single(_broker.GetQueue("net")!.Dequeue(1));
        Assert.Equal("urgent", Text(first.Message));
        _broker.CreateStream("audit").Commit("billing", 2);

        // A full queue drops its oldest to a dead-letter topic: the copy is in the queue that takes it at once.
        _broker.CreateQueue("small", [new RoutingRule(ExchangeType.Topic, "s/#")], new QueueOptions { MaxLength = 1, DeadLetterTopic = "lost" });
        _broker.CreateQueue("losses", [new RoutingRule(ExchangeType.Topic, "lost")]);
        _broker.Publish(Message("s/1", "old"));
        _broker.Publish(Message("s/1", "new"));
        Assert.Equal(1, _broker.GetQueue("losses")!.Stats().Ready);
        // Before any Rust node is asked anything: what comes next must be behind the copy on every node.
        _broker.GetQueue("losses")!.EnqueueWithPriority(Message("direct", "later"), 0);

        foreach (var i in new[] { 1, 2 })
        {
            await WaitAsync("the queue on a Rust node", async () => await _clients[i]!.QueueStatsAsync("net") is { Ready: 2, Leased: 1 });
            await WaitAsync("the exchange on a Rust node", async () => await _clients[i]!.QueueStatsAsync("bound") is { Ready: 1 });
        }

        // ---- a Rust server takes over: the lease and the order are the same ----
        var leader = await LeadWithAsync(dotnet: false);
        var rust = _clients[leader]!;
        Assert.Equal(["old", "later"], (await rust.QueueDequeueAsync("losses", 2)).Select(l => Encoding.UTF8.GetString(l.Payload)));
        Assert.True(await rust.QueueAckAsync("net", first.Token));
        var second = Assert.Single(await rust.QueueDequeueAsync("net"));
        Assert.Equal("one", Encoding.UTF8.GetString(second.Payload));
        Assert.Equal(1, await rust.PublishToExchangeAsync("ex", "a/c", Bytes("from rust")));
        Assert.True(await rust.CreateQueueAsync("rs", 3, 30_000));
        await rust.QueueEnqueueAsync("rs", "r/1", Bytes("made by rust"));
        await rust.PublishAsync("n/x", Bytes("three"));
        var held = Assert.Single(await rust.QueueDequeueAsync("rs"));
        await WaitAsync("the .NET node", () => Task.FromResult(Has("net", 2, 1) && Has("bound", 2, 0) && Has("rs", 0, 1)));

        // ---- the .NET node takes over again ----
        await LeadWithAsync(dotnet: true);
        var net = _broker!.GetQueue("net")!;
        Assert.True(net.Ack(second.Token));
        Assert.True(_broker.GetQueue("rs")!.Ack(held.Token));
        Assert.Equal(["through", "from rust"], _broker.GetQueue("bound")!.Dequeue(10).Select(l => Text(l.Message)));
        var two = Assert.Single(net.Dequeue(1));
        Assert.Equal("two", Text(two.Message));
        Assert.True(net.Nack(two.Token));
        two = Assert.Single(net.Dequeue(1));
        Assert.Equal(2, two.Attempt);
        Assert.True(net.Nack(two.Token)); // out of attempts
        Assert.Equal(1, _broker.DeadLetterCount("net"));
        Assert.Equal("two", Text(Assert.Single(_broker.PeekDeadLetters("net")).Envelope));
        Assert.Equal(2, _broker.GetStream("audit")!.GetCommitted("billing"));

        // ---- a Rust node that lost everything gets the state of the .NET leader ----
        await StopRustAsync(2);
        Wipe("r2");
        for (var i = 0; i < 20; i++) _broker.Publish(Message("fill", "f" + i));
        await StartRustAsync(2);
        await WaitAsync("its snapshot", () => Task.FromResult(File.Exists(Path.Combine(_root, "r2.raft", "raft.snapshot"))));
        await WaitAsync("the queues on the wiped node", async () => await _clients[2]!.QueueStatsAsync("net") is { Ready: 1, Dead: 1 });

        // ---- and the .NET node, wiped, gets the state of a Rust leader ----
        StopDotnet();
        await WaitAsync("a Rust leader", async () => await RustLeaderAsync() > 0);
        leader = await RustLeaderAsync();
        Assert.Equal(1, await _clients[leader]!.QueueReplayAsync("net"));
        for (var i = 0; i < 20; i++) await _clients[leader]!.PublishAsync("fill", Bytes("g" + i));
        Wipe("dotnet");
        StartDotnet();
        await WaitAsync("the wiped .NET node", () => Task.FromResult(Has("net", 2, 0) && Has("bound", 0, 2) && _broker!.GetStream("audit")?.GetCommitted("billing") == 2));
        await LeadWithAsync(dotnet: true);
        Assert.Equal(["two", "three"], _broker!.GetQueue("net")!.Dequeue(10).Select(l => Text(l.Message)));
        Assert.Equal(1, _broker.PublishToExchange("ex", "a/d", Bytes("after")));

        // ---- the line protocol of the .NET node ----
        await using (var server = new LineServer(_broker, new LineServerOptions { Port = 19919 }))
        {
            server.Start();
            await using var client = await MacbethRustClient.ConnectAsync("127.0.0.1", 19919);
            Assert.True(await client.CreateQueueAsync("lines", 3, 30_000));
            await client.QueueEnqueueAsync("lines", "l/1", Bytes("over the line"));
            var lease = Assert.Single(await client.QueueDequeueAsync("lines"));
            Assert.Equal("over the line", Encoding.UTF8.GetString(lease.Payload));
            Assert.True(await client.QueueNackAsync("lines", lease.Token));
            Assert.Equal(1, (await client.QueueStatsAsync("lines")).Ready);
        }

        // ---- AMQP: declared and filled on one implementation, consumed on the other ----
        await using (var server = new AmqpServer(_broker, new AmqpServerOptions { Port = 19920 }))
        {
            server.Start();
            await using var connection = await ConnectAmqpAsync(19920);
            await using var channel = await ChannelAsync(connection);
            await channel.QueueDeclareAsync("mq", durable: true, exclusive: false, autoDelete: false);
            await channel.ExchangeDeclareAsync("news", "topic", durable: true);
            await channel.QueueBindAsync("mq", "news", "it.*");
            await channel.BasicPublishAsync("", "mq", Bytes("direct"));
            await channel.BasicPublishAsync("news", "it.sport", Bytes("routed"));
            await channel.BasicPublishAsync("", "mq", Array.Empty<byte>());
        }

        leader = await LeadWithAsync(dotnet: false);
        await using (var connection = await ConnectAmqpAsync(19920 + leader))
        {
            await using var channel = await ChannelAsync(connection);
            Assert.Equal(["direct", "routed", ""], await DrainAsync(channel, "mq"));
            await channel.BasicPublishAsync("news", "it.news", Bytes("from rust"));
        }

        await LeadWithAsync(dotnet: true);
        await using (var server = new AmqpServer(_broker!, new AmqpServerOptions { Port = 19920 }))
        {
            server.Start();
            await using var connection = await ConnectAmqpAsync(19920);
            await using var channel = await ChannelAsync(connection);
            Assert.Equal(["from rust"], await DrainAsync(channel, "mq"));
        }
    }

    private static async Task<IConnection> ConnectAmqpAsync(int port)
    {
        var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = port, AutomaticRecoveryEnabled = false };
        for (var attempt = 0; ; attempt++)
        {
            try { return await factory.CreateConnectionAsync(); }
            catch (Exception) when (attempt < 100) { await Task.Delay(100); }
        }
    }

    private static Task<IChannel> ChannelAsync(IConnection connection) =>
        connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

    private static async Task<List<string>> DrainAsync(IChannel channel, string queue)
    {
        var all = new List<string>();
        await WaitAsync("a message in " + queue, async () =>
        {
            while (await channel.BasicGetAsync(queue, autoAck: true) is { } got) all.Add(Encoding.UTF8.GetString(got.Body.Span));
            return all.Count > 0;
        });
        return all;
    }
}
