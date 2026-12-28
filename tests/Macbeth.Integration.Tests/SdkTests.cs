using System.Text;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Core;
using Macbeth.Protocol.Mqtt;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class SdkTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-sdk", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task Service_connects_in_a_few_lines_publishes_subscribes_and_shows_live_then_offline()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();
        var url = $"mqtt://127.0.0.1:{server.LocalPort}";

        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using (var orders = await MacbethConnection.ConnectAsync(url, "orders", "orders-1"))
        {
            await orders.SubscribeAsync("shop/orders/#", m => { received.TrySetResult(m.Text); return Task.CompletedTask; });
            await orders.PublishAsync("shop/orders/created", "order-42");

            Assert.Equal("order-42", await received.Task.WaitAsync(TimeSpan.FromSeconds(10)));

            var live = MacbethServiceEndpoints.ReadInstances(broker, DateTimeOffset.UtcNow);
            var instance = Assert.Single(live);
            Assert.Equal("orders", instance.Service);
            Assert.Equal("orders-1", instance.Instance);
            Assert.True(instance.Live);
        }

        // After a clean dispose the service is announced offline, so it is no longer live.
        var afterDispose = MacbethServiceEndpoints.ReadInstances(broker, DateTimeOffset.UtcNow);
        Assert.Single(afterDispose);
        Assert.Equal("offline", afterDispose[0].Status);
        Assert.False(afterDispose[0].Live);
    }

    [Fact]
    public void Status_topic_follows_the_service_convention()
    {
        Assert.Equal("services/orders/orders-1/status", MacbethConnection.StatusTopic("orders", "orders-1"));
        Assert.True(TopicMatcher.Matches("services/+/+/status", MacbethConnection.StatusTopic("billing", "b-7")));
    }
}
