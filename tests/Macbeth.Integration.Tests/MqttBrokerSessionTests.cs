using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Integration.Tests;

/// <summary>Connection and last-will rules of the .NET MQTT broker (the Rust broker has the same tests in mqtt.rs).</summary>
public sealed class MqttBrokerSessionTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-mqtt-session", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static async Task<ReceivedMessage> NextAsync(MqttClient client)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        return await client.Messages.ReadAsync(timeout.Token);
    }

    private static MqttWill Will(string topic) => new(topic, Encoding.UTF8.GetBytes("will"));

    [Fact]
    public async Task A_refused_login_does_not_publish_its_last_will()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", Username = "u", Password = "p" });
        await server.StartAsync();

        await using var watcher = new MqttClient();
        await watcher.ConnectAsync("127.0.0.1", server.LocalPort, "watcher", "u", "p");
        await watcher.SubscribeAsync("#");

        await using (var intruder = new MqttClient())
        {
            await Assert.ThrowsAsync<MqttProtocolException>(() =>
                intruder.ConnectAsync("127.0.0.1", server.LocalPort, "intruder", "u", "wrong", will: Will("plant/valve")));
        }

        await Task.Delay(300); // time for the server to finish the refused connection
        await watcher.PublishAsync("marker", Encoding.UTF8.GetBytes("m"), qos: 1);
        Assert.Equal("marker", (await NextAsync(watcher)).Topic);
    }

    [Fact]
    public async Task A_last_will_on_a_topic_denied_by_the_acl_is_not_published()
    {
        var acl = new TopicAcl(defaultAllow: true);
        acl.Add(new AclRule("", AclAction.Publish, "secret/x", false)); // "" is the anonymous user
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", Acl = acl });
        await server.StartAsync();

        await using var watcher = new MqttClient();
        await watcher.ConnectAsync("127.0.0.1", server.LocalPort, "watcher");
        await watcher.SubscribeAsync("#");

        var device = new MqttClient();
        await device.ConnectAsync("127.0.0.1", server.LocalPort, "device", will: Will("secret/x"));
        await device.DisposeAsync(); // drops without DISCONNECT

        await Task.Delay(300);
        await watcher.PublishAsync("marker", Encoding.UTF8.GetBytes("m"), qos: 1);
        Assert.Equal("marker", (await NextAsync(watcher)).Topic);
    }

    [Fact]
    public async Task A_second_connection_with_the_same_client_id_closes_the_first()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        await using var old = new MqttClient();
        await old.ConnectAsync("127.0.0.1", server.LocalPort, "twin");
        await old.SubscribeAsync("tk/#");

        await using var current = new MqttClient();
        await current.ConnectAsync("127.0.0.1", server.LocalPort, "twin");
        await current.SubscribeAsync("tk/#");

        // The server closes the older connection, so its message stream completes without any delivery.
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Assert.False(await old.Messages.WaitToReadAsync(timeout.Token));

        await using var sender = new MqttClient();
        await sender.ConnectAsync("127.0.0.1", server.LocalPort, "sender");
        await sender.PublishAsync("tk/1", Encoding.UTF8.GetBytes("one"), qos: 1);
        Assert.Equal("tk/1", (await NextAsync(current)).Topic);
        Assert.Equal(2, server.ActiveSessions);
    }

    [Fact]
    public async Task An_empty_client_id_without_clean_session_is_refused()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        // MqttClient does not allow an empty id, so the CONNECT packet is written by hand:
        // MQTT 3.1.1, clean session 0, keep alive 60, empty client id.
        using var tcp = new System.Net.Sockets.TcpClient();
        await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
        var stream = tcp.GetStream();
        await stream.WriteAsync(new byte[] { 0x10, 12, 0, 4, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 4, 0x00, 0, 60, 0, 0 });
        var reply = new byte[4];
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await stream.ReadExactlyAsync(reply, timeout.Token);
        Assert.Equal(new byte[] { 0x20, 0x02, 0x00, 0x02 }, reply); // identifier rejected
    }

    [Fact]
    public async Task A_client_silent_past_its_keep_alive_is_dropped_and_its_will_published()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();
        await using var watcher = new MqttClient();
        await watcher.ConnectAsync("127.0.0.1", server.LocalPort, "watcher");
        await watcher.SubscribeAsync("ka/#");

        // Hand-written CONNECT with keep alive 1 and a will, then silence: MqttClient would send pings.
        using var tcp = new System.Net.Sockets.TcpClient();
        await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
        var body = new List<byte> { 0, 4, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 4, 0x06, 0, 1 };
        foreach (var text in new[] { "silent", "ka/silent", "gone" })
        {
            var bytes = Encoding.UTF8.GetBytes(text);
            body.Add(0);
            body.Add((byte)bytes.Length);
            body.AddRange(bytes);
        }
        await tcp.GetStream().WriteAsync(new byte[] { 0x10, (byte)body.Count }.Concat(body).ToArray());

        var will = await NextAsync(watcher);
        Assert.Equal("ka/silent", will.Topic);
        Assert.Equal("gone", Encoding.UTF8.GetString(will.Payload));
    }

    [Fact]
    public async Task Connections_subscriptions_and_pending_qos2_are_limited()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions
        {
            Port = 0, IpAddress = "127.0.0.1", MaxConnections = 1, MaxSubscriptionsPerSession = 2, MaxPendingQos2 = 1,
        });
        await server.StartAsync();

        await using var first = new MqttClient();
        await first.ConnectAsync("127.0.0.1", server.LocalPort, "first");
        Assert.Equal(0, await first.SubscribeAsync("a"));
        Assert.Equal(0, await first.SubscribeAsync("b"));
        await Assert.ThrowsAsync<MqttProtocolException>(() => first.SubscribeAsync("c")); // SUBACK 0x80

        await using var second = new MqttClient();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAnyAsync<Exception>(() => second.ConnectAsync("127.0.0.1", server.LocalPort, "second", cancellationToken: timeout.Token));
        Assert.False(timeout.IsCancellationRequested, "the server closes the extra connection");
    }

    [Fact]
    public async Task Too_many_unreleased_qos2_publishes_close_the_connection()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", MaxPendingQos2 = 1 });
        await server.StartAsync();

        // CONNECT, then two QoS 2 PUBLISH (topic "t", packet ids 1 and 2) without ever sending PUBREL.
        using var tcp = new System.Net.Sockets.TcpClient();
        await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
        var stream = tcp.GetStream();
        await stream.WriteAsync(new byte[] { 0x10, 13, 0, 4, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 4, 0x02, 0, 60, 0, 1, (byte)'q' });
        await stream.WriteAsync(new byte[] { 0x34, 5, 0, 1, (byte)'t', 0, 1, 0x34, 5, 0, 1, (byte)'t', 0, 2 });

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var received = new MemoryStream();
        try
        {
            await stream.CopyToAsync(received, timeout.Token);
        }
        catch (IOException)
        {
            // a reset is also a close
        }

        Assert.False(timeout.IsCancellationRequested, "the server closes the connection");
        Assert.True(received.Length <= 8, "CONNACK and at most one PUBREC");
    }

    [Fact]
    public async Task The_reserved_exchange_topics_cannot_be_written_over_mqtt()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        using (var tcp = new System.Net.Sockets.TcpClient())
        {
            await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
            var body = new List<byte> { 0, 4, (byte)'M', (byte)'Q', (byte)'T', (byte)'T', 4, 0x06, 0, 60 };
            foreach (var text in new[] { "forger", "$x/e/k", "gone" })
            {
                var bytes = Encoding.UTF8.GetBytes(text);
                body.Add(0);
                body.Add((byte)bytes.Length);
                body.AddRange(bytes);
            }
            await tcp.GetStream().WriteAsync(new byte[] { 0x10, (byte)body.Count }.Concat(body).ToArray());
            var connack = new byte[4];
            await tcp.GetStream().ReadExactlyAsync(connack);
        } // closed without DISCONNECT: the will would be published

        for (var i = 0; server.ActiveSessions > 0 && i < 50; i++) await Task.Delay(50);
        Assert.Equal(0, server.ActiveSessions);

        await using var client = new MqttClient();
        await client.ConnectAsync("127.0.0.1", server.LocalPort, "writer");
        await client.PublishAsync("$x/e/k", Encoding.UTF8.GetBytes("forged"), qos: 1);
        await client.PublishAsync("normal", Encoding.UTF8.GetBytes("ok"), qos: 1);
        Assert.Equal("normal", Assert.Single(broker.Log.Read(0, 10)).Envelope.Topic);
    }
}
