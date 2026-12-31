using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;

namespace Macbeth.Integration.Tests;

/// <summary>
/// MQTT 5 on both servers, with a third-party client (MQTTnet). The Rust cases return without running when
/// rust/target/debug/macbeth-server has not been built (cargo build -p macbeth-server).
/// </summary>
public sealed class Mqtt5Tests : IAsyncLifetime
{
    private const string Password = "s3cret";
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "macbeth-mqtt5", Guid.NewGuid().ToString("N"));
    private readonly List<IMqttClient> _clients = [];
    private MacbethBroker? _broker;
    private MqttServer? _server;
    private Process? _process;
    private int _port;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        foreach (var client in _clients) client.Dispose();
        await StopAsync();
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private async Task StopAsync()
    {
        if (_server is not null) await _server.DisposeAsync();
        _broker?.Dispose();
        (_server, _broker) = (null, null);
        if (_process is null) return;
        if (!_process.HasExited) _process.Kill(entireProcessTree: true);
        await _process.WaitForExitAsync();
        _process = null;
    }

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>A server with users <c>alice</c> and <c>bob</c>; alice may not publish or subscribe under <c>secret/</c>.</summary>
    private async Task<bool> StartAsync(string kind)
    {
        var hash = PasswordHasher.Hash(Password, 10_000);
        if (kind == "net")
        {
            var acl = new TopicAcl();
            acl.Add(new AclRule("alice", AclAction.Publish, "secret/#", false));
            acl.Add(new AclRule("alice", AclAction.Subscribe, "secret/#", false));
            _broker = new MacbethBroker(Path.Combine(_dir, "data"));
            _server = new MqttServer(_broker, new MqttServerOptions
            {
                Port = 0,
                IpAddress = "127.0.0.1",
                Acl = acl,
                Users = new Dictionary<string, string> { ["alice"] = hash, ["bob"] = hash },
                SessionDirectory = Path.Combine(_dir, "sessions"),
            });
            await _server.StartAsync();
            _port = _server.LocalPort;
            return true;
        }

        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug"));
        var exe = Path.Combine(root, OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server");
        if (!File.Exists(exe)) return false;
        File.WriteAllText(Path.Combine(_dir, "users.txt"), $"alice:{hash}\nbob:{hash}\n");
        File.WriteAllText(Path.Combine(_dir, "acl.txt"), "default allow\nrule alice publish secret/# deny\nrule alice subscribe secret/# deny\n");
        _port = FreePort();
        _process = Process.Start(new ProcessStartInfo(exe,
            $"--data \"{Path.Combine(_dir, "data")}\" --port {FreePort()} --mqtt-port {_port} --mqtt-users \"{Path.Combine(_dir, "users.txt")}\" --mqtt-acl \"{Path.Combine(_dir, "acl.txt")}\"")
        { UseShellExecute = false, CreateNoWindow = true })!;
        for (var i = 0; i < 100; i++)
        {
            try
            {
                using var probe = new TcpClient();
                await probe.ConnectAsync("127.0.0.1", _port);
                return true;
            }
            catch (SocketException) { await Task.Delay(100); }
        }

        throw new InvalidOperationException("the Rust server did not start");
    }

    private sealed class Peer
    {
        public required IMqttClient Client;
        public required MqttClientConnectResult Connected;
        public readonly ConcurrentQueue<MqttApplicationMessageReceivedEventArgs> Got = new();
        public bool Acknowledge = true;
        public string? DisconnectReason;

        public async Task<List<MqttApplicationMessage>> ReceiveAsync(int count)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (Got.Count < count && DateTime.UtcNow < deadline) await Task.Delay(20);
            Assert.True(Got.Count >= count, $"received {Got.Count} of {count}");
            return Got.Take(count).Select(e => e.ApplicationMessage).ToList();
        }

        public async Task<List<string>> AfterAQuietMomentAsync()
        {
            await Task.Delay(700);
            return Got.Select(e => Text(e.ApplicationMessage)).ToList();
        }
    }

    private static string Text(MqttApplicationMessage m) => Encoding.UTF8.GetString(m.Payload.ToArray());

    private async Task<Peer> ConnectAsync(string id, string user = "bob", Action<MqttClientOptionsBuilder>? options = null,
        bool acknowledge = true, MqttProtocolVersion version = MqttProtocolVersion.V500)
    {
        var client = new MqttClientFactory().CreateMqttClient();
        _clients.Add(client);
        var got = new ConcurrentQueue<MqttApplicationMessageReceivedEventArgs>();
        Peer? peer = null;
        client.ApplicationMessageReceivedAsync += e =>
        {
            e.AutoAcknowledge = acknowledge;
            peer!.Got.Enqueue(e);
            return Task.CompletedTask;
        };
        client.DisconnectedAsync += e =>
        {
            if (peer is not null) peer.DisconnectReason = e.Reason.ToString();
            return Task.CompletedTask;
        };
        var builder = new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", _port).WithProtocolVersion(version)
            .WithClientId(id).WithCredentials(user, Password);
        options?.Invoke(builder);
        peer = new Peer { Client = client, Connected = null! };
        peer.Connected = await client.ConnectAsync(builder.Build());
        return peer;
    }

    private static async Task<MqttClientSubscribeResultCode> SubscribeAsync(Peer peer, string filter, int qos = 1,
        bool noLocal = false, bool asPublished = false, MqttRetainHandling handling = MqttRetainHandling.SendAtSubscribe)
    {
        var topic = new MqttTopicFilterBuilder().WithTopic(filter).WithQualityOfServiceLevel((MqttQualityOfServiceLevel)qos)
            .WithNoLocal(noLocal).WithRetainAsPublished(asPublished).WithRetainHandling(handling).Build();
        var result = await peer.Client.SubscribeAsync(new MqttClientSubscribeOptions { TopicFilters = [topic] });
        return result.Items.Single().ResultCode;
    }

    private static MqttApplicationMessageBuilder Message(string topic, string payload, int qos = 1) =>
        new MqttApplicationMessageBuilder().WithTopic(topic).WithPayload(payload).WithQualityOfServiceLevel((MqttQualityOfServiceLevel)qos);

    private static void AssertProperties(MqttApplicationMessage m)
    {
        Assert.Equal("application/json", m.ContentType);
        Assert.Equal("replies/1", m.ResponseTopic);
        Assert.Equal([1, 2, 3], m.CorrelationData);
        var property = Assert.Single(m.UserProperties);
        Assert.Equal("trace", property.Name);
        Assert.Equal("abc", Encoding.UTF8.GetString(property.ValueBuffer.Span));
    }

    private static MqttApplicationMessageBuilder WithProperties(MqttApplicationMessageBuilder builder) =>
        builder.WithContentType("application/json").WithResponseTopic("replies/1").WithCorrelationData([1, 2, 3])
            .WithUserProperty("trace", Encoding.UTF8.GetBytes("abc"));

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Connects_with_reason_codes_and_an_assigned_client_id(string kind)
    {
        if (!await StartAsync(kind)) return;

        var anonymousId = await ConnectAsync("");
        Assert.Equal(MqttClientConnectResultCode.Success, anonymousId.Connected.ResultCode);
        Assert.False(string.IsNullOrEmpty(anonymousId.Connected.AssignedClientIdentifier));
        Assert.True(anonymousId.Connected.SharedSubscriptionAvailable);
        Assert.True(anonymousId.Connected.SubscriptionIdentifiersAvailable);
        Assert.Equal(1024u * 1024, anonymousId.Connected.MaximumPacketSize);
        Assert.Equal((ushort)100, anonymousId.Connected.ReceiveMaximum);

        var bad = new MqttClientFactory().CreateMqttClient();
        _clients.Add(bad);
        var refused = await bad.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", _port)
            .WithProtocolVersion(MqttProtocolVersion.V500).WithCredentials("alice", "wrong").Build());
        Assert.Equal(MqttClientConnectResultCode.BadUserNameOrPassword, refused.ResultCode);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Publish_subscribe_and_unsubscribe_say_why_they_fail(string kind)
    {
        if (!await StartAsync(kind)) return;
        var alice = await ConnectAsync("alice-1", "alice");

        var denied = await alice.Client.PublishAsync(Message("secret/x", "no").Build());
        Assert.Equal(MqttClientPublishReasonCode.NotAuthorized, denied.ReasonCode);
        var deniedExactlyOnce = await alice.Client.PublishAsync(Message("secret/x", "no", 2).Build());
        Assert.Equal(MqttClientPublishReasonCode.NotAuthorized, deniedExactlyOnce.ReasonCode);
        Assert.Equal(MqttClientSubscribeResultCode.NotAuthorized, await SubscribeAsync(alice, "secret/#"));
        Assert.Equal(MqttClientSubscribeResultCode.NotAuthorized, await SubscribeAsync(alice, "$share/g/secret/#"));
        Assert.Equal(MqttClientSubscribeResultCode.TopicFilterInvalid, await SubscribeAsync(alice, "$share//a"));
        Assert.Equal(MqttClientSubscribeResultCode.GrantedQoS2, await SubscribeAsync(alice, "a/#", 2));

        var gone = await alice.Client.UnsubscribeAsync(new MqttClientUnsubscribeOptions { TopicFilters = ["a/#"] });
        Assert.Equal(MqttClientUnsubscribeResultCode.Success, gone.Items.Single().ResultCode);
        var none = await alice.Client.UnsubscribeAsync(new MqttClientUnsubscribeOptions { TopicFilters = ["a/#"] });
        Assert.Equal(MqttClientUnsubscribeResultCode.NoSubscriptionExisted, none.Items.Single().ResultCode);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Message_properties_reach_live_retained_and_offline_subscribers(string kind)
    {
        if (!await StartAsync(kind)) return;
        var publisher = await ConnectAsync("publisher");
        var live = await ConnectAsync("live");
        await SubscribeAsync(live, "p/#");
        var sleeper = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        await SubscribeAsync(sleeper, "p/#");
        await sleeper.Client.DisconnectAsync();
        var old = await ConnectAsync("old-client", version: MqttProtocolVersion.V311);
        await SubscribeAsync(old, "p/#");

        await publisher.Client.PublishAsync(WithProperties(Message("p/1", "kept")).WithRetainFlag().Build());

        AssertProperties((await live.ReceiveAsync(1))[0]);
        Assert.Equal("kept", Text((await old.ReceiveAsync(1))[0]));

        var late = await ConnectAsync("late");
        await SubscribeAsync(late, "p/#");
        var retained = (await late.ReceiveAsync(1))[0];
        Assert.True(retained.Retain);
        AssertProperties(retained);

        var back = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        Assert.True(back.Connected.IsSessionPresent);
        AssertProperties((await back.ReceiveAsync(1))[0]);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_session_lasts_as_long_as_its_expiry_interval(string kind)
    {
        if (!await StartAsync(kind)) return;
        foreach (var (id, seconds, present) in new (string, uint, bool)[] { ("zero", 0, false), ("short", 1, false), ("long", 300, true) })
        {
            var first = await ConnectAsync(id, options: o => o.WithCleanStart(false).WithSessionExpiryInterval(seconds));
            await SubscribeAsync(first, "s/#");
            await first.Client.DisconnectAsync();
            await Task.Delay(2200);
            var again = await ConnectAsync(id, options: o => o.WithCleanStart(false).WithSessionExpiryInterval(seconds));
            Assert.True(present == again.Connected.IsSessionPresent, $"{id}: session present {again.Connected.IsSessionPresent}");
        }
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task An_expired_message_is_not_delivered(string kind)
    {
        if (!await StartAsync(kind)) return;
        var publisher = await ConnectAsync("publisher");
        var sleeper = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        await SubscribeAsync(sleeper, "e/#");
        await sleeper.Client.DisconnectAsync();

        await publisher.Client.PublishAsync(Message("e/1", "gone").WithMessageExpiryInterval(1).WithRetainFlag().Build());
        await publisher.Client.PublishAsync(Message("e/2", "stays").WithMessageExpiryInterval(100).Build());
        await Task.Delay(2200);

        var back = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        var message = (await back.ReceiveAsync(1))[0];
        Assert.Equal("stays", Text(message));
        Assert.InRange(message.MessageExpiryInterval, 1u, 98u);
        Assert.Equal(["stays"], await back.AfterAQuietMomentAsync());

        var late = await ConnectAsync("late");
        await SubscribeAsync(late, "e/1");
        Assert.Empty(await late.AfterAQuietMomentAsync());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Subscription_options_are_followed(string kind)
    {
        if (!await StartAsync(kind)) return;
        var other = await ConnectAsync("other");
        await other.Client.PublishAsync(Message("o/kept", "retained").WithRetainFlag().Build());

        var me = await ConnectAsync("me");
        await SubscribeAsync(me, "o/#", noLocal: true, asPublished: true, handling: MqttRetainHandling.DoNotSendOnSubscribe);
        await me.Client.PublishAsync(Message("o/mine", "mine").Build());
        await other.Client.PublishAsync(Message("o/live", "theirs").WithRetainFlag().Build());

        var got = await me.ReceiveAsync(1);
        Assert.True(got[0].Retain, "retain as published keeps the flag of the publisher");
        Assert.Equal(["theirs"], await me.AfterAQuietMomentAsync());

        var once = await ConnectAsync("once");
        await SubscribeAsync(once, "o/kept", handling: MqttRetainHandling.SendAtSubscribeIfNewSubscriptionOnly);
        await once.ReceiveAsync(1);
        await SubscribeAsync(once, "o/kept", handling: MqttRetainHandling.SendAtSubscribeIfNewSubscriptionOnly);
        Assert.Single(await once.AfterAQuietMomentAsync());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task No_more_messages_are_in_flight_than_the_client_accepts(string kind)
    {
        if (!await StartAsync(kind)) return;
        var slow = await ConnectAsync("slow", options: o => o.WithReceiveMaximum(2), acknowledge: false);
        await SubscribeAsync(slow, "r/#");
        var publisher = await ConnectAsync("publisher");
        for (var i = 0; i < 5; i++) await publisher.Client.PublishAsync(Message("r/x", i.ToString()).Build());

        await slow.ReceiveAsync(2);
        Assert.Equal(["0", "1"], await slow.AfterAQuietMomentAsync());
        foreach (var held in slow.Got.ToArray()) await held.AcknowledgeAsync(CancellationToken.None);
        await slow.ReceiveAsync(4);
        Assert.Equal(["0", "1", "2", "3"], await slow.AfterAQuietMomentAsync());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Topic_aliases_and_the_packet_size_of_the_client_are_honoured(string kind)
    {
        if (!await StartAsync(kind)) return;
        var small = await ConnectAsync("small", options: o => o.WithMaximumPacketSize(200));
        await SubscribeAsync(small, "t/#");
        var publisher = await ConnectAsync("publisher");
        Assert.True(publisher.Connected.TopicAliasMaximum >= 1);

        await publisher.Client.PublishAsync(Message("t/long/name", "first").WithTopicAlias(1).Build());
        var aliased = new MqttApplicationMessage { PayloadSegment = Encoding.UTF8.GetBytes("second"), TopicAlias = 1, QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce };
        await publisher.Client.PublishAsync(aliased);
        await publisher.Client.PublishAsync(Message("t/big", new string('x', 1000)).Build());
        await publisher.Client.PublishAsync(Message("t/after", "third").Build());

        var got = await small.ReceiveAsync(3);
        Assert.Equal(["first", "second", "third"], got.Select(Text));
        Assert.Equal("t/long/name", got[1].Topic);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_will_waits_for_its_delay_and_keeps_its_properties(string kind)
    {
        if (!await StartAsync(kind)) return;
        var watcher = await ConnectAsync("watcher");
        await SubscribeAsync(watcher, "w/#");

        Action<MqttClientOptionsBuilder> Will(string topic, uint delay) => o => o.WithWillTopic(topic).WithWillPayload("gone")
            .WithWillDelayInterval(delay).WithSessionExpiryInterval(300).WithWillContentType("text/plain");

        // Asked for by the client: published although it says goodbye.
        var polite = await ConnectAsync("polite", options: Will("w/polite", 0));
        await polite.Client.DisconnectAsync(new MqttClientDisconnectOptionsBuilder().WithReason(MqttClientDisconnectOptionsReason.DisconnectWithWillMessage).Build());
        var first = (await watcher.ReceiveAsync(1))[0];
        Assert.Equal("w/polite", first.Topic);
        Assert.Equal("text/plain", first.ContentType);

        // A client that drops and is back before the delay has no will published; one that stays away has.
        var back = await ConnectAsync("back", options: Will("w/back", 2));
        var away = await ConnectAsync("away", options: Will("w/away", 2));
        back.Client.Dispose();
        away.Client.Dispose();
        await Task.Delay(500);
        Assert.Single(watcher.Got);
        await ConnectAsync("back", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        var second = (await watcher.ReceiveAsync(2))[1];
        Assert.Equal("w/away", second.Topic);
        await Task.Delay(700);
        Assert.Equal(2, watcher.Got.Count);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_taken_over_client_is_told(string kind)
    {
        if (!await StartAsync(kind)) return;
        var first = await ConnectAsync("twin");
        await ConnectAsync("twin");
        for (var i = 0; i < 100 && first.DisconnectReason is null; i++) await Task.Delay(50);
        Assert.Equal("SessionTakenOver", first.DisconnectReason);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Properties_of_retained_and_waiting_messages_survive_a_restart(string kind)
    {
        if (!await StartAsync(kind)) return;
        var sleeper = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        await SubscribeAsync(sleeper, "k/#");
        await sleeper.Client.DisconnectAsync();
        var publisher = await ConnectAsync("publisher");
        await publisher.Client.PublishAsync(WithProperties(Message("k/1", "kept")).WithRetainFlag().Build());

        await StopAsync();
        Assert.True(await StartAsync(kind));

        var back = await ConnectAsync("sleeper", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        Assert.True(back.Connected.IsSessionPresent);
        AssertProperties((await back.ReceiveAsync(1))[0]);
        var late = await ConnectAsync("late");
        await SubscribeAsync(late, "k/#");
        AssertProperties((await late.ReceiveAsync(1))[0]);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_shared_subscription_gives_each_message_to_one_member(string kind)
    {
        if (!await StartAsync(kind)) return;
        var first = await ConnectAsync("worker-1");
        var second = await ConnectAsync("worker-2", version: MqttProtocolVersion.V311);
        var other = await ConnectAsync("another-group");
        Assert.Equal(MqttClientSubscribeResultCode.GrantedQoS1, await SubscribeAsync(first, "$share/jobs/j/#"));
        Assert.Equal(MqttClientSubscribeResultCode.GrantedQoS1, await SubscribeAsync(second, "$share/jobs/j/#"));
        await SubscribeAsync(other, "$share/audit/j/#");

        var publisher = await ConnectAsync("publisher");
        for (var i = 0; i < 6; i++) await publisher.Client.PublishAsync(Message("j/x", i.ToString()).Build());

        await other.ReceiveAsync(6);
        await first.ReceiveAsync(3);
        await second.ReceiveAsync(3);
        Assert.Equal(3, (await first.AfterAQuietMomentAsync()).Count);
        Assert.Equal(3, (await second.AfterAQuietMomentAsync()).Count);

        // With one member gone the other takes everything; a shared subscription gets no retained message.
        await first.Client.DisconnectAsync();
        for (var i = 6; i < 8; i++) await publisher.Client.PublishAsync(Message("j/x", i.ToString()).WithRetainFlag().Build());
        await second.ReceiveAsync(5);
        var late = await ConnectAsync("late");
        await SubscribeAsync(late, "$share/new/j/#");
        Assert.Empty(await late.AfterAQuietMomentAsync());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Deliveries_name_the_subscriptions_they_matched(string kind)
    {
        if (!await StartAsync(kind)) return;
        var publisher = await ConnectAsync("publisher");
        await publisher.Client.PublishAsync(Message("i/kept", "retained").WithRetainFlag().Build());

        var me = await ConnectAsync("me", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        async Task WithIdAsync(string filter, uint id) => await me.Client.SubscribeAsync(
            new MqttClientSubscribeOptionsBuilder().WithSubscriptionIdentifier(id).WithTopicFilter(f => f.WithTopic(filter).WithAtLeastOnceQoS()).Build());
        await WithIdAsync("i/#", 7);
        Assert.Equal([7u], (await me.ReceiveAsync(1))[0].SubscriptionIdentifiers);
        await WithIdAsync("i/+", 300000);
        await me.ReceiveAsync(2);

        await publisher.Client.PublishAsync(Message("i/live", "both").Build());
        Assert.Equal([7u, 300000u], (await me.ReceiveAsync(3))[2].SubscriptionIdentifiers.Order());

        // Kept with the session, so a message that waited names them too.
        await me.Client.DisconnectAsync();
        await publisher.Client.PublishAsync(Message("i/waited", "later").Build());
        await StopAsync();
        Assert.True(await StartAsync(kind));
        var back = await ConnectAsync("me", options: o => o.WithCleanStart(false).WithSessionExpiryInterval(300));
        Assert.Equal([7u, 300000u], (await back.ReceiveAsync(1))[0].SubscriptionIdentifiers.Order());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_server_uses_the_topic_aliases_of_the_client(string kind)
    {
        if (!await StartAsync(kind)) return;
        var client = await ConnectAsync("aliased", options: o => o.WithTopicAliasMaximum(1));
        await SubscribeAsync(client, "al/#");
        var publisher = await ConnectAsync("publisher");
        foreach (var (topic, payload) in new[] { ("al/one", "1"), ("al/one", "2"), ("al/two", "3") })
            await publisher.Client.PublishAsync(Message(topic, payload).Build());

        var got = await client.ReceiveAsync(3);
        Assert.Equal(["al/one", "", "al/two"], got.Select(m => m.Topic));
        Assert.Equal([1, 1, 0], got.Select(m => (int)m.TopicAlias));
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_retained_message_keeps_its_quality_of_service(string kind)
    {
        if (!await StartAsync(kind)) return;
        var publisher = await ConnectAsync("publisher");
        await publisher.Client.PublishAsync(Message("q/2", "two", 2).WithRetainFlag().Build());
        await publisher.Client.PublishAsync(Message("q/1", "one", 1).WithRetainFlag().Build());
        await StopAsync();
        Assert.True(await StartAsync(kind));

        var late = await ConnectAsync("late");
        await SubscribeAsync(late, "q/#", 2);
        var got = (await late.ReceiveAsync(2)).OrderBy(m => m.Topic).ToList();
        Assert.Equal(MqttQualityOfServiceLevel.AtLeastOnce, got[0].QualityOfServiceLevel);
        Assert.Equal(MqttQualityOfServiceLevel.ExactlyOnce, got[1].QualityOfServiceLevel);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_client_that_asks_is_given_a_response_topic_prefix(string kind)
    {
        if (!await StartAsync(kind)) return;
        var asking = await ConnectAsync("asker", options: o => o.WithRequestResponseInformation());
        Assert.Equal("reply/asker/", asking.Connected.ResponseInformation);
        var plain = await ConnectAsync("plain");
        Assert.True(string.IsNullOrEmpty(plain.Connected.ResponseInformation));
    }
}
