using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Macbeth.Core;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using Macbeth.Protocol.Amqp;
using Macbeth.Protocol.Line;
using Macbeth.Protocol.Mqtt;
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
        _broker = new MacbethBroker(Path.Combine(_root, "dotnet"), new BrokerOptions { Replicated = true, Portable = true, Acl = new TopicAcl() });
        _node = ClusterNode.Start(_broker, new ClusterOptions
        {
            NodeId = "n0",
            Listen = "127.0.0.1:" + Raft[0],
            Peers = new Dictionary<string, string> { ["n1"] = "127.0.0.1:" + Raft[1], ["n2"] = "127.0.0.1:" + Raft[2] },
            Token = Token,
            SnapshotEntries = 8,
            ElectionTimeout = TimeSpan.FromSeconds(3),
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
        var start = new ProcessStartInfo(_exe, $"--data \"{Path.Combine(_root, "r" + i)}\" --port {Line[i]} --mqtt-port {19930 + i} --amqp-port {19920 + i} --cluster-id n{i} --cluster-listen 127.0.0.1:{Raft[i]} --cluster-snapshot-entries 8 --cluster-election-ms 3000 {peers}")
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

    private static async Task<(MQTTnet.IMqttClient Client, System.Threading.Channels.ChannelReader<MQTTnet.MqttApplicationMessage> Got)> Mqtt5Async(int port, string id, string? filter = null)
    {
        var client = new MQTTnet.MqttClientFactory().CreateMqttClient();
        var got = System.Threading.Channels.Channel.CreateUnbounded<MQTTnet.MqttApplicationMessage>();
        client.ApplicationMessageReceivedAsync += e => { got.Writer.TryWrite(e.ApplicationMessage); return Task.CompletedTask; };
        await client.ConnectAsync(new MQTTnet.MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MQTTnet.Formatter.MqttProtocolVersion.V500).WithClientId(id).Build());
        if (filter is not null)
        {
            await client.SubscribeAsync(new MQTTnet.MqttClientSubscribeOptions
            {
                TopicFilters = [new MQTTnet.MqttTopicFilterBuilder().WithTopic(filter).WithAtLeastOnceQoS().Build()],
            });
        }

        return (client, got.Reader);
    }

    private static async Task ExpectAsync(System.Threading.Channels.ChannelReader<MQTTnet.MqttApplicationMessage> got, string topic,
        [System.Runtime.CompilerServices.CallerLineNumber] int line = 0)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var message = await got.ReadAsync(limit.Token);
        Assert.Equal(topic, message.Topic);
        Assert.True(message.ContentType == "text/plain", $"{topic}: content type '{message.ContentType}', retain {message.Retain}, qos {message.QualityOfServiceLevel}, caller line {line}");
        Assert.Equal("trace", Assert.Single(message.UserProperties).Name);
    }

    /// <summary>The options of a queue, changed whoever leads, hold whoever leads next.</summary>
    [Fact]
    public async Task Queue_options_change_across_leaders_of_both_implementations()
    {
        if (!File.Exists(_exe)) return; // build it first: cargo build -p macbeth-server

        await StartRustAsync(1);
        await StartRustAsync(2);
        StartDotnet();

        await LeadWithAsync(dotnet: true);
        var queue = _broker!.CreateQueue("limited", [new RoutingRule(ExchangeType.Direct, "")], new QueueOptions { MaxLength = 1, RejectWhenFull = true });
        queue.EnqueueWithPriority(Message("t", "one"), 0);
        Assert.Throws<QueueFullException>(() => queue.EnqueueWithPriority(Message("t", "two"), 0));

        var leader = await LeadWithAsync(dotnet: false);
        var full = await Assert.ThrowsAsync<InvalidOperationException>(() => _clients[leader]!.QueueEnqueueAsync("limited", "t", Bytes("two")));
        Assert.Contains("queue full", full.Message);
        Assert.True(await _clients[leader]!.SetQueueOptionsAsync("limited", new RustQueueOptions(MaxDeliveries: 7, MaxLength: 2, RejectWhenFull: true)));
        await _clients[leader]!.QueueEnqueueAsync("limited", "t", Bytes("two"));
        // Enough entries for snapshots: a node that comes back must have the options too.
        for (var i = 0; i < 30; i++) await _clients[leader]!.TryLockAsync("acme", "noise" + i, "n", TimeSpan.FromMinutes(5));

        await LeadWithAsync(dotnet: true);
        queue = _broker!.GetQueue("limited")!;
        Assert.Equal(7, queue.Options.MaxDeliveries);
        Assert.Throws<QueueFullException>(() => queue.EnqueueWithPriority(Message("t", "three"), 0));
        Assert.True(_broker.SetQueueOptions("limited", new QueueOptions { MaxLength = 1 }));
        Assert.True(Has("limited", ready: 1, leased: 0));

        leader = await LeadWithAsync(dotnet: false);
        await _clients[leader]!.QueueEnqueueAsync("limited", "t", Bytes("four"));
        Assert.Equal(1, (await _clients[leader]!.QueueStatsAsync("limited")).Ready);
    }

    /// <summary>A lock taken whoever leads is held whoever leads next.</summary>
    [Fact]
    public async Task Locks_are_kept_across_leaders_of_both_implementations()
    {
        if (!File.Exists(_exe)) return; // build it first: cargo build -p macbeth-server
        var ttl = TimeSpan.FromMinutes(5);

        await StartRustAsync(1);
        await StartRustAsync(2);
        StartDotnet();

        await LeadWithAsync(dotnet: true);
        var first = await _broker!.ClusterLocks.TryLockAsync("acme", "from-net", "one", ttl);
        Assert.NotNull(first);

        var leader = await LeadWithAsync(dotnet: false);
        Assert.Null(await _clients[leader]!.TryLockAsync("acme", "from-net", "two", ttl));
        var second = await _clients[leader]!.TryLockAsync("acme", "from-rust", "three", ttl);
        Assert.True(second > first);
        // Enough entries for snapshots: a node that comes back must have the locks too.
        for (var i = 0; i < 30; i++) await _clients[leader]!.TryLockAsync("acme", "noise" + i, "n", ttl);

        await LeadWithAsync(dotnet: true);
        Assert.Null(await _broker!.ClusterLocks.TryLockAsync("acme", "from-rust", "four", ttl));
        Assert.Equal(("three", second!.Value), await HolderAsync("from-rust"));
        Assert.Equal(("one", first!.Value), await HolderAsync("from-net"));

        async Task<(string, long)> HolderAsync(string name) =>
            await _broker!.ClusterLocks.GetLockAsync("acme", name) is { } held ? (held.Owner, held.Token) : ("", 0);
    }

    [Fact]
    public async Task Mqtt5_properties_cross_the_cluster_both_ways()
    {
        if (!File.Exists(_exe)) return; // build it first: cargo build -p macbeth-server

        await StartRustAsync(1);
        await StartRustAsync(2);
        StartDotnet();
        await using var server = new Macbeth.Protocol.Mqtt.MqttServer(_broker!, new Macbeth.Protocol.Mqtt.MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        static MQTTnet.MqttApplicationMessage Published(string topic) => new MQTTnet.MqttApplicationMessageBuilder()
            .WithTopic(topic).WithPayload("x").WithContentType("text/plain").WithUserProperty("trace", Bytes("1"))
            .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtLeastOnce).WithRetainFlag().Build();

        // The .NET node leads: what is published to it reaches a subscriber of a Rust node.
        await LeadWithAsync(dotnet: true);
        var onRust = await Mqtt5Async(19931, "on-rust", "c/#");
        var here = await Mqtt5Async(server.LocalPort, "net-publisher");
        await here.Client.PublishAsync(Published("c/from-net"));
        await ExpectAsync(onRust.Got, "c/from-net");

        // A Rust node leads: and the other way round, also for what is retained.
        var leader = await LeadWithAsync(dotnet: false);
        await using var again = new Macbeth.Protocol.Mqtt.MqttServer(_broker!, new Macbeth.Protocol.Mqtt.MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await again.StartAsync();
        var onNet = await Mqtt5Async(again.LocalPort, "on-net", "d/#");
        var there = await Mqtt5Async(19930 + leader, "rust-publisher");
        await there.Client.PublishAsync(Published("d/from-rust"));
        await ExpectAsync(onNet.Got, "d/from-rust");
        var late = await Mqtt5Async(again.LocalPort, "late", "d/#");
        await ExpectAsync(late.Got, "d/from-rust");

        foreach (var client in new[] { onRust.Client, here.Client, onNet.Client, there.Client, late.Client }) client.Dispose();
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

        // Headers and words rules, a long name, the key, a time to live, a delayed retry, ACL and a retained message.
        var longName = "colours-" + new string('x', 80);
        _broker.CreateQueue(longName, [new RoutingRule(ExchangeType.Headers, "any,color=red")]);
        _broker.CreateQueue("words", [new RoutingRule(ExchangeType.Words, "it.*")]);
        _broker.Publish(new MessageEnvelope("color=red", Bytes("red"), 1234, "key 1"));
        _broker.Publish(Message("it.sport", "word"));
        _broker.CreateQueue("brief", [new RoutingRule(ExchangeType.Topic, "brief")], new QueueOptions { MessageTtl = TimeSpan.FromSeconds(2) });
        _broker.Publish(Message("brief", "too old soon"));
        _broker.CreateQueue("retry", [new RoutingRule(ExchangeType.Topic, "retry")], new QueueOptions { MaxDeliveries = 5 });
        _broker.Publish(Message("retry", "again later"));
        var retried = Assert.Single(_broker.GetQueue("retry")!.Dequeue(1));
        Assert.True(_broker.GetQueue("retry")!.Nack(retried.Token, TimeSpan.FromSeconds(3)));
        _broker.AddAclRule(new AclRule("eve", AclAction.Publish, "secret/#", Allow: false));
        _broker.Publish(Message("state/net", "kept by .net"), retain: true);

        foreach (var i in new[] { 1, 2 })
        {
            await WaitAsync("the delayed retry on a Rust node", async () => await _clients[i]!.QueueStatsAsync("retry") is { Delayed: 1, Ready: 0 });
            await WaitAsync("the queue on a Rust node", async () => await _clients[i]!.QueueStatsAsync("net") is { Ready: 2, Leased: 1 });
            await WaitAsync("the exchange on a Rust node", async () => await _clients[i]!.QueueStatsAsync("bound") is { Ready: 1 });
        }

        // ---- a Rust server takes over: the lease and the order are the same ----
        var leader = await LeadWithAsync(dotnet: false);
        var rust = _clients[leader]!;
        var word = Assert.Single(await rust.QueueDequeueAsync("words"));
        Assert.Equal("word", Encoding.UTF8.GetString(word.Payload));
        Assert.True(await rust.QueueAckAsync("words", word.Token));
        await WaitAsync("the time to live and the retry delay", async () => await rust.QueueStatsAsync("retry") is { Delayed: 1 } && await Task.Delay(4000).ContinueWith(_ => true));
        Assert.Empty(await rust.QueueDequeueAsync("brief"));
        Assert.Equal(1, (await rust.QueueStatsAsync("brief")).Dead);
        var again = Assert.Single(await rust.QueueDequeueAsync("retry"));
        Assert.Equal("again later", Encoding.UTF8.GetString(again.Payload));
        Assert.True(await rust.QueueAckAsync("retry", again.Token));
        await using (var mqtt = new MqttClient())
        {
            await mqtt.ConnectAsync("127.0.0.1", 19930 + leader, "sensor");
            await mqtt.PublishAsync("state/rust", Bytes("kept by rust"), qos: 1, retain: true);
        }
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
        await WaitAsync("the wiped .NET node", () => Task.FromResult(Has("net", 2, 0) && Has("bound", 0, 2) && _broker!.GetStream("audit")?.GetCommitted("billing") == 2
            && !_broker!.Acl!.IsAllowed("eve", AclAction.Publish, "secret/x") && _broker!.GetRetained("state/+").Count == 2));
        // All of this comes from the Rust leader's snapshot.
        Assert.False(_broker!.Acl!.IsAllowed("eve", AclAction.Publish, "secret/x"));
        Assert.Equal(["kept by .net", "kept by rust"], _broker.GetRetained("state/+").OrderBy(m => m.Topic, StringComparer.Ordinal).Select(Text));
        Assert.Equal(1, _broker.DeadLetterCount("brief"));
        await LeadWithAsync(dotnet: true);
        Assert.Equal(["two", "three"], _broker!.GetQueue("net")!.Dequeue(10).Select(l => Text(l.Message)));
        Assert.Equal(1, _broker.PublishToExchange("ex", "a/d", Bytes("after")));
        var red = Assert.Single(_broker.GetQueue(longName)!.Dequeue(1));
        Assert.Equal(("red", "key 1", 1234L, "color=red"), (Text(red.Message), red.Message.Key, red.Message.TimestampMs, red.Message.Topic));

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

    [Fact]
    public async Task Queues_of_a_dotnet_cluster_are_converted_and_then_a_rust_node_joins()
    {
        if (!File.Exists(_exe)) return;
        int[] raft = [19941, 19942, 19943, 19944];
        var brokers = new MacbethBroker?[3];
        var nodes = new ClusterNode?[3];
        void Start(int i, bool portable)
        {
            brokers[i] = new MacbethBroker(Path.Combine(_root, "c" + i), new BrokerOptions { Replicated = true, Portable = portable });
            nodes[i] = ClusterNode.Start(brokers[i]!, new ClusterOptions
            {
                NodeId = "n" + i,
                Listen = "127.0.0.1:" + raft[i],
                Peers = Enumerable.Range(0, 3).Where(o => o != i).ToDictionary(o => "n" + o, o => "127.0.0.1:" + raft[o]),
                Token = Token,
                SnapshotEntries = 8,
                ElectionTimeout = TimeSpan.FromSeconds(3),
            });
        }

        void StopAll()
        {
            for (var i = 0; i < 3; i++)
            {
                nodes[i]?.Dispose();
                brokers[i]?.Dispose();
            }
        }

        async Task<MacbethBroker> LeaderAsync()
        {
            var leader = -1;
            await WaitAsync("a .NET leader", () => Task.FromResult((leader = Array.FindIndex(nodes, n => n!.Role == RaftRole.Leader)) >= 0));
            return brokers[leader]!;
        }

        try
        {
            for (var i = 0; i < 3; i++) Start(i, portable: false);
            var broker = await LeaderAsync();
            var jobs = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Topic, "job/#")], new QueueOptions { MaxDeliveries = 2 });
            broker.DeclareExchange("ex", ExchangeType.Fanout);
            broker.CreateQueue("bound", [new RoutingRule(ExchangeType.Direct, "")]);
            broker.Bind("ex", "bound", "all");
            for (var m = 1; m <= 5; m++) broker.Publish(new MessageEnvelope("job/x", Bytes("m" + m), 100 + m, "k" + m));
            broker.PublishToExchange("ex", "any", Bytes("through"));
            var held = jobs.Dequeue(3);
            Assert.True(jobs.Ack(held[0].Token));
            Assert.True(jobs.Reject(held[1].Token)); // m2 is dead, m3 stays leased
            StopAll();

            // The same data, now with Portable: queues are as before until they are converted.
            for (var i = 0; i < 3; i++) Start(i, portable: true);
            broker = await LeaderAsync();
            broker.Publish(new MessageEnvelope("job/x", Bytes("m6"), 106));
            var converted = 0;
            await WaitAsync("the conversion", () =>
            {
                broker = brokers[Array.FindIndex(nodes, n => n!.Role == RaftRole.Leader)]!;
                converted = broker.ConvertQueues();
                return Task.FromResult(true);
            });
            Assert.Equal(2, converted);
            jobs = broker.GetQueue("jobs")!;
            Assert.Equal((3, 1), (jobs.Stats().Ready, jobs.Stats().InFlight));
            Assert.Equal(1, broker.DeadLetterCount("jobs"));
            Assert.True(jobs.Ack(held[2].Token)); // the lease taken before the conversion still works
            var next = Assert.Single(jobs.Dequeue(1));
            Assert.Equal(("m4", "k4", 104L), (Text(next.Message), next.Message.Key, next.Message.TimestampMs));
            broker.Publish(Message("job/x", "m7"));
            Assert.Equal(3, jobs.Stats().Ready);
            Assert.Equal(1, broker.PublishToExchange("ex", "any", Bytes("after")));

            // Now a Rust server can join and is given the queues.
            var peers = string.Join(' ', Enumerable.Range(0, 3).Select(o => $"--cluster-peer n{o}=127.0.0.1:{raft[o]}"));
            var start = new ProcessStartInfo(_exe, $"--data \"{Path.Combine(_root, "r1")}\" --port {Line[1]} --mqtt-port 0 --cluster-id n3 --cluster-listen 127.0.0.1:{raft[3]} --cluster-snapshot-entries 8 --cluster-election-ms 3000 --cluster-join {peers}")
            { UseShellExecute = false, CreateNoWindow = true };
            start.Environment["MACBETH_CLUSTER_TOKEN"] = Token;
            _servers[1] = Process.Start(start)!;
            await WaitAsync("the Rust server", async () =>
            {
                try { _clients[1] ??= await MacbethRustClient.ConnectAsync("127.0.0.1", Line[1]); return true; }
                catch (SocketException) { return false; }
            });
            nodes[Array.FindIndex(nodes, n => n!.Role == RaftRole.Leader)]!.AddNode("n3", "127.0.0.1:" + raft[3]);
            await WaitAsync("the queues on the Rust node", async () => await _clients[1]!.QueueStatsAsync("jobs") is { Ready: 3, Leased: 1, Dead: 1 });
            await WaitAsync("the exchange queue on the Rust node", async () => await _clients[1]!.QueueStatsAsync("bound") is { Ready: 2 });
        }
        finally
        {
            StopAll();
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
