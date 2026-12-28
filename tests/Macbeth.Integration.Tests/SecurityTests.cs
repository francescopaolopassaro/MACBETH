using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Routing;
using System.Net;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Protocol.Mqtt;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class SecurityTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-sec", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public void Password_hash_verifies_and_never_contains_plaintext()
    {
        var hash = PasswordHasher.Hash("correct horse", iterations: 10_000);
        Assert.DoesNotContain("correct horse", hash);
        Assert.True(PasswordHasher.Verify("correct horse", hash));
        Assert.False(PasswordHasher.Verify("wrong", hash));
        Assert.False(PasswordHasher.Verify("correct horse", "not-a-hash"));
    }

    [Fact]
    public void Api_key_is_stored_only_as_hash_and_can_be_revoked()
    {
        var store = new ApiKeyStore();
        var key = store.Create(ApiRole.Reader);

        Assert.True(store.TryValidate(key, out var role));
        Assert.Equal(ApiRole.Reader, role);
        Assert.True(store.Revoke(key));
        Assert.False(store.TryValidate(key, out _));
    }

    [Fact]
    public async Task Orchestra_rejects_missing_key_and_reader_writes()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var reader = keys.Create(ApiRole.Reader);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        using var anonymous = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/v1/streams")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await anonymous.GetAsync("/api/v1/health")).StatusCode);

        using var readerClient = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        readerClient.DefaultRequestHeaders.Add("X-Api-Key", reader);
        Assert.Equal(HttpStatusCode.OK, (await readerClient.GetAsync("/api/v1/streams")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await readerClient.PostAsync("/api/v1/streams", new StringContent("{\"name\":\"x\"}", Encoding.UTF8, "application/json"))).StatusCode);
    }

    [Fact]
    public async Task Mqtt_hashed_users_accept_right_password_only()
    {
        using var broker = new MacbethBroker(_root);
        var users = new Dictionary<string, string> { ["plc-7"] = PasswordHasher.Hash("s3cret", iterations: 10_000) };
        await using var server = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", Users = users });
        await server.StartAsync();

        await using (var ok = new MqttClient())
        {
            await ok.ConnectAsync("127.0.0.1", server.LocalPort, "plc-7-ok", "plc-7", "s3cret");
        }

        await using var bad = new MqttClient();
        await Assert.ThrowsAsync<MqttProtocolException>(() => bad.ConnectAsync("127.0.0.1", server.LocalPort, "plc-7-bad", "plc-7", "nope"));
    }
}
