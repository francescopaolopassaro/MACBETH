using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class BulkPublishTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-bulk", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task Bulk_publish_delivers_every_message_with_bounded_in_flight_work()
    {
        using var broker = new MacbethBroker(_root);
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1" });
        await server.StartAsync();
        var url = $"mqtt://127.0.0.1:{server.LocalPort}";

        const int total = 2000;
        var received = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var reader = await MacbethConnection.ConnectAsync(url, "meter-reader", "reader-1");
        await reader.SubscribeAsync("meters/#", _ =>
        {
            if (Interlocked.Increment(ref received) == total) done.TrySetResult();
            return Task.CompletedTask;
        });

        await using var writer = await MacbethConnection.ConnectAsync(url, "meter-writer", "writer-1");
        var messages = Enumerable.Range(0, total).Select(i => ($"meters/{i % 50}/reading", (object)new { id = i, kwh = i * 0.1 }));
        var sent = await writer.PublishManyAsync(messages, maxInFlight: 64);

        Assert.Equal(total, sent);
        await done.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(total, received);
    }
}
