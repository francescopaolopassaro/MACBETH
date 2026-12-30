using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Auth;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class AuthTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-auth", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private static async Task<WebApplication> StartAsync(MacbethBroker broker, string? initialPassword = null)
    {
        var secrets = new InMemorySecretStore();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(new ApiKeyStore());
        builder.Services.AddSingleton<ISecretStore>(secrets);
        builder.Services.AddSingleton(new LocalUserService(secrets));
        builder.Services.AddSingleton(new SessionStore());
        var app = builder.Build();
        // Lets a test say that a request comes from another machine.
        app.Use((context, next) =>
        {
            if (context.Request.Headers.ContainsKey("X-Test-Remote")) context.Connection.RemoteIpAddress = IPAddress.Parse("203.0.113.7");
            return next(context);
        });
        app.MapMacbethAuth();
        app.MapMacbethOrchestra();
        await app.Services.GetRequiredService<LocalUserService>().EnsureDefaultAdminAsync(initialPassword: initialPassword);
        await app.StartAsync();
        return app;
    }

    private static StringContent Json(string body) => new(body, Encoding.UTF8, "application/json");

    [Fact]
    public async Task The_default_password_is_not_accepted_from_another_machine()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartAsync(broker);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Test-Remote", "1");

        Assert.Equal(HttpStatusCode.Forbidden, (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"admin\"}"))).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"wrong\"}"))).StatusCode);
    }

    [Fact]
    public async Task A_chosen_initial_password_replaces_admin_and_works_from_another_machine()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartAsync(broker, "a-first-password-1234");
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Test-Remote", "1");

        Assert.Equal(HttpStatusCode.Unauthorized, (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"admin\"}"))).StatusCode);
        var login = await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"a-first-password-1234\"}"));
        Assert.Equal(HttpStatusCode.OK, login.StatusCode);
        Assert.Contains("\"mustChangePassword\":true", await login.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Default_admin_must_change_password_before_using_the_api()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartAsync(broker);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };

        // Wrong password is refused.
        Assert.Equal(HttpStatusCode.Unauthorized, (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"nope\"}"))).StatusCode);

        // The default login works but flags the password change.
        var login = await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"admin\"}"));
        Assert.Equal(HttpStatusCode.OK, login.StatusCode);
        var session = await login.Content.ReadFromJsonAsync<LoginBody>();
        Assert.NotNull(session);
        Assert.True(session!.MustChangePassword);
        Assert.Equal("Admin", session.Role);

        using var api = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        api.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", session.Token);
        Assert.Equal((HttpStatusCode)423, (await api.GetAsync("/api/v1/streams")).StatusCode);

        // Weak new passwords are refused: too short, or the default one.
        Assert.Equal(HttpStatusCode.BadRequest, (await api.PostAsync("/api/v1/auth/password", Json("{\"currentPassword\":\"admin\",\"newPassword\":\"short\"}"))).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await api.PostAsync("/api/v1/auth/password", Json("{\"currentPassword\":\"admin\",\"newPassword\":\"admin\"}"))).StatusCode);

        // A strong password is accepted, and the API opens up.
        Assert.Equal(HttpStatusCode.NoContent, (await api.PostAsync("/api/v1/auth/password", Json("{\"currentPassword\":\"admin\",\"newPassword\":\"correct-horse-battery\"}"))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await api.GetAsync("/api/v1/streams")).StatusCode);

        // The default password no longer works; the new one does.
        Assert.Equal(HttpStatusCode.Unauthorized, (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"admin\"}"))).StatusCode);
        var relogin = await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"correct-horse-battery\"}"));
        Assert.False((await relogin.Content.ReadFromJsonAsync<LoginBody>())!.MustChangePassword);
    }

    [Fact]
    public async Task Logout_revokes_the_session()
    {
        using var broker = new MacbethBroker(_root);
        await using var app = await StartAsync(broker);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        var token = (await (await http.PostAsync("/api/v1/auth/login", Json("{\"username\":\"admin\",\"password\":\"admin\"}"))).Content.ReadFromJsonAsync<LoginBody>())!.Token;

        using var api = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        api.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        Assert.Equal(HttpStatusCode.NoContent, (await api.PostAsync("/api/v1/auth/logout", null)).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await api.GetAsync("/api/v1/streams")).StatusCode);
    }

    private sealed record LoginBody(string Token, string Role, bool MustChangePassword);
}
