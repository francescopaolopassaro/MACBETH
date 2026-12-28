using System.Net;
using Macbeth.Core.Security;
using Macbeth.Core.State;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.State.Redis;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class StateAuthTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-state-auth", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task State_endpoints_refuse_anonymous_calls_and_accept_an_admin_key()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var admin = keys.Create(ApiRole.Admin);
        var store = new InMemoryStateStore();

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<IPresenceStore>(store);
        builder.Services.AddSingleton<IDeduplicationStore>(store);
        builder.Services.AddSingleton<IRateLimiter>(store);
        builder.Services.AddSingleton<IDeviceShadowStore>(store);
        await using var app = builder.Build();
        app.MapMacbethState();
        await app.StartAsync();

        using var anonymous = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/v1/state/presence/lamp-1?tenant=home")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/v1/state/shadow/lamp-1?tenant=home")).StatusCode);

        using var authorized = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        authorized.DefaultRequestHeaders.Add("X-Api-Key", admin);
        Assert.NotEqual(HttpStatusCode.Unauthorized, (await authorized.GetAsync("/api/v1/state/presence/lamp-1?tenant=home")).StatusCode);
    }
}
