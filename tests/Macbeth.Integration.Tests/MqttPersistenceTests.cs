using System.Net.Sockets;
using System.Text;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Integration.Tests;

/// <summary>Kept sessions, redelivery and outbound QoS 2 of the .NET broker.</summary>
public sealed class MqttPersistenceTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-persist", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static async Task<MqttServer> StartAsync(MacbethBroker broker, MqttServerOptions? options = null)
    {
        var server = new MqttServer(broker, options ?? new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();
        return server;
    }

    private static async Task<ReceivedMessage> NextAsync(MqttClient client)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        return await client.Messages.ReadAsync(timeout.Token);
    }

    private static string Text(ReceivedMessage m) => Encoding.UTF8.GetString(m.Payload);

    [Fact]
    public async Task A_dead_letter_published_to_its_topic_reaches_mqtt_subscribers()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = await StartAsync(broker);
        await using var watcher = new MqttClient();
        await watcher.ConnectAsync("127.0.0.1", server.LocalPort, "watcher");
        await watcher.SubscribeAsync("jobs.failed", 1);

        var queue = broker.CreateQueue("jobs", [new RoutingRule(ExchangeType.Direct, "jobs/new")],
            new QueueOptions { MaxDeliveries = 1, DeadLetterTopic = "jobs.failed" });
        broker.Publish(new Macbeth.Core.MessageEnvelope("jobs/new", "boom"u8.ToArray(), 1));
        Assert.True(queue.Nack(Assert.Single(queue.Dequeue(1)).Token));

        Assert.Equal("boom", Text(await NextAsync(watcher)));
    }

    [Fact]
    public async Task A_session_whose_client_stays_away_expires_also_across_a_restart()
    {
        var options = new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", SessionExpiry = TimeSpan.FromSeconds(5) };
        async Task<bool> ConnectAsync(MqttServer server, string id)
        {
            await using var client = new MqttClient();
            await client.ConnectAsync("127.0.0.1", server.LocalPort, id, cleanSession: false);
            var present = client.SessionPresent;
            await client.DisconnectAsync();
            return present;
        }

        using var broker = new MacbethBroker(_root);
        await using (var server = await StartAsync(broker, options))
        {
            await using var connected = new MqttClient();
            await connected.ConnectAsync("127.0.0.1", server.LocalPort, "stays", cleanSession: false);
            Assert.False(await ConnectAsync(server, "away"));
            Assert.True(await ConnectAsync(server, "away"));
            await Task.Delay(8000);
            Assert.Single(Directory.GetFiles(Path.Combine(_root, "mqtt-sessions"), "*.session")); // only the connected one
            Assert.False(await ConnectAsync(server, "away"));
        }

        // The time away goes on while the server is stopped.
        await Task.Delay(6000);
        await using var restarted = await StartAsync(broker, options);
        Assert.False(await ConnectAsync(restarted, "away"));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Messages_published_while_offline_arrive_after_a_broker_restart(byte qos)
    {
        using (var broker = new MacbethBroker(_root))
        await using (var server = await StartAsync(broker))
        {
            await using (var device = new MqttClient())
            {
                await device.ConnectAsync("127.0.0.1", server.LocalPort, "device", cleanSession: false);
                Assert.False(device.SessionPresent);
                Assert.Equal(qos, await device.SubscribeAsync("cmd/#", qos));
                await device.DisconnectAsync();
            }

            await using var sender = new MqttClient();
            await sender.ConnectAsync("127.0.0.1", server.LocalPort, "sender");
            await sender.PublishAsync("cmd/a", Encoding.UTF8.GetBytes("one"), qos: 1);
            await sender.PublishAsync("cmd/b", Encoding.UTF8.GetBytes("two"), qos: 2);
        }

        using var again = new MacbethBroker(_root);
        await using var restarted = await StartAsync(again);
        await using var back = new MqttClient();
        await back.ConnectAsync("127.0.0.1", restarted.LocalPort, "device", cleanSession: false);
        Assert.True(back.SessionPresent);
        var first = await NextAsync(back);
        var second = await NextAsync(back);
        Assert.Equal(("one", "two"), (Text(first), Text(second)));
        Assert.Equal(qos, second.Qos);
        Assert.False(back.Messages.TryRead(out _));
    }

    [Fact]
    public async Task An_unacknowledged_message_is_sent_again_with_the_duplicate_flag()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = await StartAsync(broker);

        // CONNECT (id "raw", clean session off) and SUBSCRIBE "t" at QoS 1, by hand so that nothing is acknowledged.
        var connect = new byte[] { 0x10, 15, 0, 4, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 4, 0x00, 0, 60, 0, 3, (byte)'r', (byte)'a', (byte)'w' };
        var subscribe = new byte[] { 0x82, 6, 0, 1, 0, 1, (byte)'t', 1 };

        async Task<byte[]> ReadAsync(Stream stream)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var head = new byte[2];
            await stream.ReadExactlyAsync(head, timeout.Token);
            var body = new byte[head[1]];
            await stream.ReadExactlyAsync(body, timeout.Token);
            return [head[0], .. body];
        }

        await using var sender = new MqttClient();
        await sender.ConnectAsync("127.0.0.1", server.LocalPort, "sender");
        byte[] original;
        using (var tcp = new TcpClient())
        {
            await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
            await tcp.GetStream().WriteAsync(connect);
            await ReadAsync(tcp.GetStream());
            await tcp.GetStream().WriteAsync(subscribe);
            await ReadAsync(tcp.GetStream());
            await sender.PublishAsync("t", "x"u8.ToArray(), qos: 1);
            original = await ReadAsync(tcp.GetStream());
        }

        for (var i = 0; server.ActiveSessions > 1 && i < 50; i++) await Task.Delay(50);
        using var back = new TcpClient();
        await back.ConnectAsync("127.0.0.1", server.LocalPort);
        await back.GetStream().WriteAsync(connect);
        Assert.Equal(new byte[] { 0x20, 1, 0 }, await ReadAsync(back.GetStream())); // session present
        var again = await ReadAsync(back.GetStream());
        Assert.Equal(0x32, original[0]);
        Assert.Equal(0x3A, again[0]); // the same PUBLISH with DUP set
        Assert.Equal(original[1..], again[1..]);
    }

    [Fact]
    public async Task A_clean_session_or_another_user_does_not_inherit_the_session()
    {
        using var broker = new MacbethBroker(_root);
        var users = new Dictionary<string, string>
        {
            ["ann"] = Macbeth.Core.Security.PasswordHasher.Hash("ann-password"),
            ["bob"] = Macbeth.Core.Security.PasswordHasher.Hash("bob-password"),
        };
        await using var server = await StartAsync(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", Users = users });

        async Task<bool> ConnectAsync(string user, bool clean)
        {
            await using var client = new MqttClient();
            await client.ConnectAsync("127.0.0.1", server.LocalPort, "shared", user, user + "-password", cleanSession: clean);
            var present = client.SessionPresent;
            await client.DisconnectAsync();
            return present;
        }

        Assert.False(await ConnectAsync("ann", clean: false));
        Assert.True(await ConnectAsync("ann", clean: false));
        Assert.False(await ConnectAsync("bob", clean: false));
        Assert.False(await ConnectAsync("ann", clean: false));
        Assert.False(await ConnectAsync("ann", clean: true));
        Assert.False(await ConnectAsync("ann", clean: false));
    }

    [Fact]
    public async Task Delivery_QoS_is_never_above_the_QoS_of_the_publish()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = await StartAsync(broker);
        await using var subscriber = new MqttClient();
        await subscriber.ConnectAsync("127.0.0.1", server.LocalPort, "sub");
        await subscriber.SubscribeAsync("t", 2);
        await using var sender = new MqttClient();
        await sender.ConnectAsync("127.0.0.1", server.LocalPort, "pub");
        foreach (byte qos in new byte[] { 0, 1, 2 })
        {
            await sender.PublishAsync("t", "x"u8.ToArray(), qos);
            Assert.Equal(qos, (await NextAsync(subscriber)).Qos);
        }
    }

    [Fact]
    public async Task The_number_of_kept_sessions_and_the_messages_kept_for_each_are_limited()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = await StartAsync(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", MaxPersistentSessions = 1, MaxQueuedMessages = 2 });

        async Task<MqttClient> ConnectAsync(string id)
        {
            var client = new MqttClient();
            await client.ConnectAsync("127.0.0.1", server.LocalPort, id, cleanSession: false);
            return client;
        }

        await using (var first = await ConnectAsync("kept"))
        {
            await first.SubscribeAsync("t", 1);
            await first.DisconnectAsync();
        }

        for (var i = 0; i < 2; i++)
        {
            await using var extra = await ConnectAsync("over-the-limit");
            Assert.False(extra.SessionPresent);
            await extra.DisconnectAsync();
        }

        await using var sender = new MqttClient();
        await sender.ConnectAsync("127.0.0.1", server.LocalPort, "sender");
        foreach (var text in new[] { "1", "2", "3" }) await sender.PublishAsync("t", Encoding.UTF8.GetBytes(text), 1);

        await using var back = await ConnectAsync("kept");
        Assert.Equal(("2", "3"), (Text(await NextAsync(back)), Text(await NextAsync(back)))); // the oldest was dropped
    }
}
