using System.Net;
using System.Net.Http.Json;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class SecretEndpointTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-secret-api", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task Only_admins_write_secrets_and_values_are_never_returned()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var reader = keys.Create(ApiRole.Reader);
        var admin = keys.Create(ApiRole.Admin);
        var secrets = new InMemorySecretStore();

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(secrets);
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        var baseUri = new Uri(app.Urls.First());
        using var readerClient = new HttpClient { BaseAddress = baseUri };
        readerClient.DefaultRequestHeaders.Add("X-Api-Key", reader);
        using var adminClient = new HttpClient { BaseAddress = baseUri };
        adminClient.DefaultRequestHeaders.Add("X-Api-Key", admin);

        var body = new StringContent("{\"value\":\"registry-token-123\"}", Encoding.UTF8, "application/json");
        Assert.Equal(HttpStatusCode.Forbidden, (await readerClient.PutAsync("/api/v1/secrets/registry.token", body)).StatusCode);

        body = new StringContent("{\"value\":\"registry-token-123\"}", Encoding.UTF8, "application/json");
        Assert.Equal(HttpStatusCode.OK, (await adminClient.PutAsync("/api/v1/secrets/registry.token", body)).StatusCode);

        var list = await readerClient.GetStringAsync("/api/v1/secrets");
        Assert.Contains("registry.token", list);
        Assert.DoesNotContain("registry-token-123", list);
        Assert.Equal("registry-token-123", await secrets.GetAsync("registry.token"));

        Assert.Equal(HttpStatusCode.BadRequest, (await adminClient.PutAsync("/api/v1/secrets/bad%20name", new StringContent("{\"value\":\"x\"}", Encoding.UTF8, "application/json"))).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await readerClient.DeleteAsync("/api/v1/secrets/registry.token")).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await adminClient.DeleteAsync("/api/v1/secrets/registry.token")).StatusCode);
    }
}
