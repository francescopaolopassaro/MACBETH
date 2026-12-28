using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Sdk;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class QueueClientTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-queue-client", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public async Task Queue_client_enqueues_retries_acks_and_dead_letters()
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
        await queue.CreateAsync("orders", maxDeliveries: 2, leaseSeconds: 30);
        await queue.EnqueueAsync("orders/created", new { id = 1 });
        await queue.EnqueueAsync("orders/created", new { id = 2 });

        // Ack path: the first message is processed and confirmed.
        var first = await queue.DequeueAsync("orders", max: 1);
        Assert.Single(first);
        Assert.Equal(1, first[0].Json<OrderDto>()!.Id);
        Assert.True(await queue.AckAsync("orders", first[0].Token));

        // Retry path: the second message is rejected, comes back, and is then dead-lettered after two tries.
        var attempt1 = await queue.DequeueAsync("orders", max: 1);
        Assert.Equal(2, attempt1[0].Json<OrderDto>()!.Id);
        Assert.True(await queue.NackAsync("orders", attempt1[0].Token, delaySeconds: 0));

        var attempt2 = await queue.DequeueAsync("orders", max: 1);
        Assert.Equal(2, attempt2[0].Attempt);
        Assert.True(await queue.NackAsync("orders", attempt2[0].Token, delaySeconds: 0));

        // Nothing left to deliver: the message is in the dead-letter queue.
        Assert.Empty(await queue.DequeueAsync("orders", max: 1));
        Assert.Equal(1, await queue.ReplayDeadLettersAsync("orders"));
        var replayed = await queue.DequeueAsync("orders", max: 1);
        Assert.Equal(2, replayed[0].Json<OrderDto>()!.Id);
        Assert.True(await queue.AckAsync("orders", replayed[0].Token));
    }

    private sealed record OrderDto(int Id);
}
