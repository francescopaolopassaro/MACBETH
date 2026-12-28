using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Sdk;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class OverflowDrainerTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-drain", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public async Task Drainer_delivers_spilled_messages_and_retries_failures_without_loss()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var admin = keys.Create(ApiRole.Admin);

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(keys);
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        using var queue = new MacbethQueueClient(app.Urls.First(), admin);
        await queue.CreateAsync("overflow", maxDeliveries: 10, leaseSeconds: 30);

        // Three messages were spilled while the target was saturated.
        await queue.EnqueueAsync("orders/created", "order-1");
        await queue.EnqueueAsync("orders/created", "order-2");
        await queue.EnqueueAsync("orders/created", "order-3");

        var delivered = new List<string>();
        var failOnce = true;
        var drainer = new OverflowDrainer(queue, "overflow", (topic, bytes, _) =>
        {
            // The second message fails the first time it is tried; it must come back and be delivered later.
            var text = Encoding.UTF8.GetString(bytes);
            if (text == "order-2" && failOnce)
            {
                failOnce = false;
                throw new TimeoutException("target still busy");
            }
            delivered.Add(text);
            return Task.CompletedTask;
        });

        var firstPass = await drainer.DrainOnceAsync(batch: 10, retryDelaySeconds: 0);
        Assert.Equal(2, firstPass);

        var secondPass = await drainer.DrainOnceAsync(batch: 10, retryDelaySeconds: 0);
        Assert.Equal(1, secondPass);

        Assert.Equal(["order-1", "order-3", "order-2"], delivered);
        var stats = await queue.StatsAsync("overflow");
        Assert.Equal(0, stats.GetProperty("ready").GetInt32() + stats.GetProperty("inFlight").GetInt32() + stats.GetProperty("delayed").GetInt32());
    }
}
