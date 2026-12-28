using Microsoft.AspNetCore.Hosting;
using Macbeth.Orchestra;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.AspNetCore.Builder;
using System.Net.Http.Json;
using System.Text;
using Macbeth.Core;
using Macbeth.Core.Security;
using Macbeth.Core.State;
using Macbeth.Delivery;
using Macbeth.Iot;
using Macbeth.Protocol.Mqtt;
using Macbeth.Services;
using Macbeth.State.Redis;

namespace Macbeth.Integration.Tests;

public sealed class EndToEndTests : IDisposable
{
    private const string TestAdminKey = "test-admin-key-0123456789";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-e2e", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task Mqtt_publish_is_pushed_to_subscriber_and_stored_in_log()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        await using var subscriber = new MqttClient();
        await subscriber.ConnectAsync("127.0.0.1", server.LocalPort, "sub-1");
        await subscriber.SubscribeAsync("sensors/+/temp", qos: 1);

        await using var publisher = new MqttClient();
        await publisher.ConnectAsync("127.0.0.1", server.LocalPort, "pub-1");
        await publisher.PublishAsync("sensors/room1/temp", Encoding.UTF8.GetBytes("21.5"), qos: 1);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var message = await subscriber.Messages.ReadAsync(timeout.Token);
        Assert.Equal("sensors/room1/temp", message.Topic);
        Assert.Equal("21.5", Encoding.UTF8.GetString(message.Payload));

        Assert.Equal(1, broker.Log.NextOffset);
    }

    [Fact]
    public async Task Mqtt_qos2_publish_reaches_log_exactly_once()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        await using var publisher = new MqttClient();
        await publisher.ConnectAsync("127.0.0.1", server.LocalPort, "pub-q2");
        await publisher.PublishAsync("exact/once", Encoding.UTF8.GetBytes("x"), qos: 2);

        Assert.Equal(1, broker.Log.NextOffset);
    }

    [Fact]
    public async Task Mqtt_retained_message_is_delivered_to_late_subscriber()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        await using (var publisher = new MqttClient())
        {
            await publisher.ConnectAsync("127.0.0.1", server.LocalPort, "pub-r");
            await publisher.PublishAsync("config/mode", Encoding.UTF8.GetBytes("eco"), qos: 1, retain: true);
        }

        await using var late = new MqttClient();
        await late.ConnectAsync("127.0.0.1", server.LocalPort, "late");
        await late.SubscribeAsync("config/#", qos: 1);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var message = await late.Messages.ReadAsync(timeout.Token);
        Assert.Equal("eco", Encoding.UTF8.GetString(message.Payload));
        Assert.True(message.Retain);
    }

    [Fact]
    public async Task Mqtt_rejects_wrong_credentials()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions
        {
            Port = 0,
            IpAddress = "127.0.0.1",
            Username = "user",
            Password = "secret",
        });
        await server.StartAsync();

        await using var client = new MqttClient();
        await Assert.ThrowsAsync<MqttProtocolException>(() =>
            client.ConnectAsync("127.0.0.1", server.LocalPort, "intruder", "user", "wrong"));
    }

    [Fact]
    public async Task Mqtt_acl_blocks_denied_publish()
    {
        using var broker = new MacbethBroker(_root);
        var acl = new TopicAcl(defaultAllow: true);
        acl.Add(new AclRule("sensor", AclAction.Publish, "admin/#", Allow: false));
        await using var server = new MqttServer(broker, new MqttServerOptions
        {
            Port = 0,
            IpAddress = "127.0.0.1",
            Acl = acl,
        });
        await server.StartAsync();

        await using var client = new MqttClient();
        await client.ConnectAsync("127.0.0.1", server.LocalPort, "sensor", "sensor", null);
        await client.PublishAsync("admin/reboot", Encoding.UTF8.GetBytes("now"), qos: 1);
        await client.PublishAsync("sensors/x", Encoding.UTF8.GetBytes("ok"), qos: 1);

        Assert.Equal(1, broker.Log.NextOffset);
    }

    [Fact]
    public async Task Control_plane_http_publish_then_queue_worker_acks()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartControlPlaneAsync(broker);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Api-Key", TestAdminKey);

        var created = await http.PostAsJsonAsync("/api/v1/queues", new { name = "orders", rules = new[] { new { type = "Topic", pattern = "orders/#" } } });
        Assert.Equal(System.Net.HttpStatusCode.Created, created.StatusCode);

        var published = await http.PostAsJsonAsync("/api/v1/messages", new { topic = "orders/new", payload = "order-1", key = (string?)null, retain = false });
        Assert.Equal(System.Net.HttpStatusCode.Accepted, published.StatusCode);

        var leases = await (await http.PostAsync("/api/v1/queues/orders/dequeue?max=1", null))
            .Content.ReadFromJsonAsync<List<Dictionary<string, System.Text.Json.JsonElement>>>();
        Assert.Single(leases!);
        var token = leases![0]["token"].GetString();

        var acked = await (await http.PostAsJsonAsync("/api/v1/queues/orders/ack", new { token }))
            .Content.ReadFromJsonAsync<Dictionary<string, bool>>();
        Assert.True(acked!["acked"]);
    }

    [Fact]
    public async Task Control_plane_unknown_queue_returns_404()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartControlPlaneAsync(broker);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Api-Key", TestAdminKey);

        var response = await http.GetAsync("/api/v1/queues/missing/stats");
        Assert.Equal(System.Net.HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task Service_request_reply_round_trip_with_two_instances()
    {
        using var broker = new MacbethBroker(_root);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));

        var instanceA = new ServiceHost(broker, "pricing", (req, _) => Task.FromResult($"A:{req.Body.ToUpperInvariant()}"));
        var instanceB = new ServiceHost(broker, "pricing", (req, _) => Task.FromResult($"B:{req.Body.ToUpperInvariant()}"));
        _ = instanceA.RunAsync(cts.Token);
        _ = instanceB.RunAsync(cts.Token);

        var client = new ServiceClient(broker, "checkout");
        var replies = new List<string>();
        for (var i = 0; i < 4; i++)
        {
            replies.Add(await client.CallAsync("pricing", "sku-" + i, TimeSpan.FromSeconds(5), cts.Token));
        }

        Assert.All(replies, r => Assert.True(r.StartsWith("A:") || r.StartsWith("B:")));
        Assert.Contains(replies, r => r.EndsWith("SKU-0"));
        cts.Cancel();
    }

    [Fact]
    public async Task Service_handler_error_is_returned_to_caller()
    {
        using var broker = new MacbethBroker(_root);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var host = new ServiceHost(broker, "fragile", (_, _) => throw new InvalidOperationException("boom"));
        _ = host.RunAsync(cts.Token);

        var client = new ServiceClient(broker, "caller");
        var ex = await Assert.ThrowsAsync<ServiceCallException>(() =>
            client.CallAsync("fragile", "x", TimeSpan.FromSeconds(5), cts.Token));
        Assert.Contains("boom", ex.Message);
        cts.Cancel();
    }

    [Fact]
    public async Task Iot_device_status_drives_presence_and_shadow_round_trip()
    {
        using var broker = new MacbethBroker(_root);
        var state = new InMemoryStateStore();
        using var gateway = new IotGateway(broker, state, state);

        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        await using var device = new MqttClient();
        await device.ConnectAsync("127.0.0.1", server.LocalPort, "thermo-1", keepAliveSeconds: 30);
        await device.PublishAsync(IotTopics.Status("acme", "thermo-1"), Encoding.UTF8.GetBytes("online"), qos: 1, retain: true);
        await device.PublishAsync(IotTopics.Telemetry("acme", "thermo-1"), Encoding.UTF8.GetBytes("{\"t\":21}"), qos: 1);

        await WaitUntilAsync(() => gateway.IsOnlineAsync("acme", "thermo-1"));
        Assert.True(await gateway.IsOnlineAsync("acme", "thermo-1"));

        await gateway.SetDesiredAsync("acme", "thermo-1", "{\"setpoint\":20}");
        var shadow = await gateway.ReportAsync("acme", "thermo-1", "{\"setpoint\":20,\"current\":21}");
        Assert.Equal(2, shadow.Version);
        Assert.Contains("current", shadow.ReportedJson);

        await gateway.ApplyStatusAsync("acme", "thermo-1", "offline");
        Assert.False(await gateway.IsOnlineAsync("acme", "thermo-1"));
    }

    [Fact]
    public async Task Iot_last_will_marks_device_offline()
    {
        using var broker = new MacbethBroker(_root);
        var state = new InMemoryStateStore();
        using var gateway = new IotGateway(broker, state, state);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();

        var device = new MqttClient();
        await device.ConnectAsync(
            "127.0.0.1",
            server.LocalPort,
            "sensor-lw",
            keepAliveSeconds: 0,
            will: new MqttWill(IotTopics.Status("acme", "sensor-lw"), Encoding.UTF8.GetBytes("offline"), Qos: 1, Retain: true));
        await device.PublishAsync(IotTopics.Status("acme", "sensor-lw"), Encoding.UTF8.GetBytes("online"), qos: 1);
        await WaitUntilAsync(() => gateway.IsOnlineAsync("acme", "sensor-lw"));

        // Drop the TCP connection without DISCONNECT: the broker must publish the will.
        await device.DisposeAsync();
        await WaitUntilAsync(async () => !await gateway.IsOnlineAsync("acme", "sensor-lw"));
        Assert.False(await gateway.IsOnlineAsync("acme", "sensor-lw"));
    }

    [Fact]
    public async Task Redis_state_store_is_optional_and_in_memory_rate_limit_works()
    {
        var store = new InMemoryStateStore();
        var first = await store.TryAcquireAsync("acme", "api", limit: 2, window: TimeSpan.FromMinutes(1));
        var second = await store.TryAcquireAsync("acme", "api", limit: 2, window: TimeSpan.FromMinutes(1));
        var third = await store.TryAcquireAsync("acme", "api", limit: 2, window: TimeSpan.FromMinutes(1));

        Assert.True(first.Allowed);
        Assert.True(second.Allowed);
        Assert.False(third.Allowed);
        Assert.True(await store.TryMarkAsync("acme", "msg-1", TimeSpan.FromMinutes(1)));
        Assert.False(await store.TryMarkAsync("acme", "msg-1", TimeSpan.FromMinutes(1)));
    }

    private static async Task<WebApplication> StartControlPlaneAsync(MacbethBroker broker)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        var apiKeys = new ApiKeyStore();
        apiKeys.Register(TestAdminKey, ApiRole.Admin);
        builder.Services.AddSingleton(apiKeys);
        builder.Services.AddSingleton(new InMemoryStateStore());
        builder.Services.AddSingleton<Macbeth.Core.State.IPresenceStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
        builder.Services.AddSingleton<Macbeth.Core.State.IDeduplicationStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
        builder.Services.AddSingleton<Macbeth.Core.State.IRateLimiter>(sp => sp.GetRequiredService<InMemoryStateStore>());
        builder.Services.AddSingleton<Macbeth.Core.State.IDeviceShadowStore>(sp => sp.GetRequiredService<InMemoryStateStore>());

        var app = builder.Build();
        app.MapMacbethOrchestra();
        app.MapMacbethState();
        await app.StartAsync();
        return app;
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(20);
        }

        throw new TimeoutException("Condition was not met in time.");
    }

    private static Task WaitUntilAsync(Func<Task<bool>> condition, bool _ = true) => WaitUntilAsync(condition);

    private static async Task WaitUntilAsync(Func<bool> condition) => await WaitUntilAsync(() => Task.FromResult(condition()));
}
