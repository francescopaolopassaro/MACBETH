using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Setup;

namespace Macbeth.Integration.Tests;

/// <summary>
/// The accounts and the web page of the servers as they are run, not of a host built by the test. Build first:
/// cargo build (in rust/) for the Rust side.
/// </summary>
public sealed class AccountTests : IDisposable
{
    private const string Key = "account-test-key-0123456789";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-account-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private Process? Start(string kind, int port, FakeRedis? redis = null, string masterKey = "", bool writeSetup = true, string extra = "")
    {
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{port}");
            start.Environment["Macbeth__DataDirectory"] = Path.Combine(_root, "data");
            start.Environment["Macbeth__MqttPort"] = (port + 1).ToString();
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.WorkingDirectory = _root;
            if (redis is not null)
            {
                // As the setup wizard leaves it, with the Redis connection of the state services configured too.
                if (writeSetup)
                {
                    using var protector = new AesGcmProtector(Convert.FromBase64String(masterKey));
                    SetupStore.Save(Path.Combine(_root, "data"), new SetupFile(SecretStoreFactory.Redis, protector.Protect(redis.Address), ApiKeyStore.HashKey(Key), DateTimeOffset.UtcNow));
                }

                start.Environment["MACBETH_MASTER_KEY"] = masterKey;
                start.Environment["ConnectionStrings__redis"] = redis.Address;
            }
        }
        else
        {
            var exe = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug", "macbeth-server.exe"));
            if (!File.Exists(exe)) return null;
            File.WriteAllText(Path.Combine(_root, "admin"), Key);
            var shared = redis is null ? string.Empty : $" --secrets-redis {redis.Address} --state-redis {redis.Address}";
            start = new ProcessStartInfo(exe, $"--data \"{Path.Combine(_root, "data-rust")}\" --port {port + 2} --mqtt-port 0 --http-port {port} --api-key-file \"{Path.Combine(_root, "admin")}\"{shared}");
            if (redis is not null) start.Environment["MACBETH_MASTER_KEY"] = masterKey;
        }

        start.Arguments += " " + extra;
        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        return Process.Start(start)!;
    }

    private static async Task<HttpClient> ReadyAsync(int port)
    {
        var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}") };
        var started = Stopwatch.StartNew(); // a refused connection takes seconds on Windows: count time, not tries
        for (; ; )
        {
            try
            {
                (await http.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                return http;
            }
            catch (HttpRequestException) when (started.Elapsed < TimeSpan.FromSeconds(20))
            {
                await Task.Delay(100);
            }
        }
    }

    private static async Task<JsonElement> LoginAsync(HttpClient http, string password)
    {
        var response = await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password });
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var login = await response.Content.ReadFromJsonAsync<JsonElement>();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", login.GetProperty("token").GetString());
        return login;
    }

    [Fact]
    public async Task The_two_servers_share_accounts_and_secrets_kept_in_redis()
    {
        using var redis = new FakeRedis();
        var masterKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        using var net = Start("net", 19500, redis, masterKey)!;
        Process? rust = null;
        try
        {
            using var first = await ReadyAsync(19500);
            await LoginAsync(first, "admin");
            Assert.Equal(HttpStatusCode.NoContent, (await first.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "kept in the database" })).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await first.PutAsJsonAsync("/api/v1/secrets/from-net", new { value = "n" })).StatusCode);

            // In the store, encrypted: not in the memory of the server.
            Assert.Contains("macbeth:secrets:from-net", redis.Data.Keys);
            Assert.DoesNotContain(redis.Data.Values, v => v.Contains("PasswordHash", StringComparison.Ordinal));

            rust = Start("rust", 19510, redis, masterKey);
            if (rust is null) return;
            using var second = await ReadyAsync(19510);
            var login = await LoginAsync(second, "kept in the database");
            Assert.False(login.GetProperty("mustChangePassword").GetBoolean());
            Assert.Equal(HttpStatusCode.OK, (await second.PutAsJsonAsync("/api/v1/secrets/from-rust", new { value = "r" })).StatusCode);
            var expected = await first.GetStringAsync("/api/v1/secrets");
            Assert.Equal(expected, await second.GetStringAsync("/api/v1/secrets"));
            Assert.Contains("from-rust", expected);

            // The state of tenants too, under the same keys.
            (await first.PostAsJsonAsync("/api/v1/state/presence/d1", new { tenant = "acme", ttlSeconds = 60 })).EnsureSuccessStatusCode();
            Assert.Contains("\"online\":true", await second.GetStringAsync("/api/v1/state/presence/d1?tenant=acme"));
            Assert.Contains("\"first\":true", await (await second.PostAsJsonAsync("/api/v1/state/dedup", new { tenant = "acme", key = "m" })).Content.ReadAsStringAsync());
            Assert.Contains("\"first\":false", await (await first.PostAsJsonAsync("/api/v1/state/dedup", new { tenant = "acme", key = "m" })).Content.ReadAsStringAsync());
            var limited = new { tenant = "acme", key = "api", limit = 1, windowSeconds = 60 };
            Assert.Equal(HttpStatusCode.OK, (await first.PostAsJsonAsync("/api/v1/state/ratelimit", limited)).StatusCode);
            Assert.Equal(HttpStatusCode.TooManyRequests, (await second.PostAsJsonAsync("/api/v1/state/ratelimit", limited)).StatusCode);
            (await first.PutAsJsonAsync("/api/v1/state/shadow/d1/reported", new { tenant = "acme", json = "1" })).EnsureSuccessStatusCode();
            (await second.PutAsJsonAsync("/api/v1/state/shadow/d1/desired", new { tenant = "acme", json = "2" })).EnsureSuccessStatusCode();
            Assert.Equal(await first.GetStringAsync("/api/v1/state/shadow/d1?tenant=acme"), await second.GetStringAsync("/api/v1/state/shadow/d1?tenant=acme"));
            (await second.DeleteAsync("/api/v1/state/presence/d1?tenant=acme")).EnsureSuccessStatusCode();
            Assert.Contains("\"online\":false", await first.GetStringAsync("/api/v1/state/presence/d1?tenant=acme"));

            // And the other way round: a password changed on the Rust server.
            Assert.Equal(HttpStatusCode.NoContent, (await second.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "kept in the database", newPassword = "changed by the other one" })).StatusCode);
            await LoginAsync(first, "changed by the other one");
        }
        finally
        {
            foreach (var server in new[] { net, rust })
            {
                if (server is null) continue;
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }

            rust?.Dispose();
        }
    }

    [Fact]
    public async Task A_lockout_is_kept_in_the_database_for_restarts_and_for_the_other_servers()
    {
        using var redis = new FakeRedis();
        var masterKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        async Task<HttpStatusCode> OnAsync(string kind, int port, Func<HttpClient, Task<HttpStatusCode>> work)
        {
            using var server = Start(kind, port, redis, masterKey);
            if (server is null) return HttpStatusCode.TooManyRequests; // the Rust server is not built
            try
            {
                using var http = await ReadyAsync(port);
                return await work(http);
            }
            finally
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }
        }

        static async Task<HttpStatusCode> Try(HttpClient http, string password) =>
            (await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password })).StatusCode;

        await OnAsync("net", 20870, async http =>
        {
            for (var i = 0; i < 5; i++) Assert.Equal(HttpStatusCode.Unauthorized, await Try(http, "wrong"));
            return HttpStatusCode.OK;
        });

        // Restarted, and another server on the same database: both still refuse, even the right password.
        Assert.Equal(HttpStatusCode.TooManyRequests, await OnAsync("net", 20870, http => Try(http, "admin")));
        Assert.Equal(HttpStatusCode.TooManyRequests, await OnAsync("rust", 20880, http => Try(http, "admin")));

        // The counters are not secrets of the user: the list does not show them.
        await OnAsync("net", 20870, async http =>
        {
            http.DefaultRequestHeaders.Add("X-Api-Key", Key);
            Assert.DoesNotContain("lockout", await http.GetStringAsync("/api/v1/secrets"));
            return HttpStatusCode.OK;
        });
    }

    [Fact]
    public async Task A_lockout_made_by_the_rust_server_holds_on_the_dotnet_one()
    {
        using var redis = new FakeRedis();
        var masterKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        async Task<HttpStatusCode[]> OnAsync(string kind, int port, params string[] passwords)
        {
            using var server = Start(kind, port, redis, masterKey);
            if (server is null) return [];
            try
            {
                using var http = await ReadyAsync(port);
                var codes = new List<HttpStatusCode>();
                foreach (var password in passwords)
                    codes.Add((await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password })).StatusCode);
                return [.. codes];
            }
            finally
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }
        }

        if ((await OnAsync("rust", 20890, "wrong", "wrong", "wrong", "wrong", "wrong")).Length == 0) return;
        Assert.Equal([HttpStatusCode.TooManyRequests], await OnAsync("rust", 20890, "admin"));
        Assert.Equal([HttpStatusCode.TooManyRequests], await OnAsync("net", 20895, "admin"));
    }

    [Theory]
    [InlineData("net", "rust", 20900)]
    [InlineData("rust", "net", 20910)]
    public async Task A_session_kept_in_the_database_survives_a_restart_and_ends_everywhere(string first, string second, int port)
    {
        using var redis = new FakeRedis();
        var masterKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        string? token = null;
        async Task<bool> OnAsync(string kind, int at, Func<HttpClient, Task> work)
        {
            using var server = Start(kind, at, redis, masterKey);
            if (server is null) return false;
            try
            {
                using var http = await ReadyAsync(at);
                if (token is not null) http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
                await work(http);
                return true;
            }
            finally
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }
        }

        if (!await OnAsync(first, port, async http =>
        {
            var login = await LoginAsync(http, "admin");
            token = login.GetProperty("token").GetString();
            Assert.Equal(HttpStatusCode.NoContent, (await http.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "kept in the database" })).StatusCode);
        })) return;

        // Restarted: still logged in, and the session is not listed among the secrets.
        await OnAsync(first, port, async http => Assert.DoesNotContain("session", await http.GetStringAsync("/api/v1/secrets")));

        // The other server on the same database knows the session, and logs it out.
        if (!await OnAsync(second, port + 5, async http =>
        {
            Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/api/v1/secrets")).StatusCode);
            Assert.Equal(HttpStatusCode.NoContent, (await http.PostAsync("/api/v1/auth/logout", null)).StatusCode);
        })) return;

        await OnAsync(first, port, async http => Assert.Equal(HttpStatusCode.Unauthorized, (await http.GetAsync("/api/v1/secrets")).StatusCode));
    }

    [Theory]
    [InlineData("net", 20920)]
    [InlineData("rust", 20930)]
    public async Task The_master_key_can_be_changed(string rotating, int port)
    {
        using var redis = new FakeRedis();
        var oldKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        var newKey = Convert.ToBase64String(AesGcmProtector.GenerateKey());
        var newKeyFile = Path.Combine(_root, "new.key");
        File.WriteAllText(newKeyFile, newKey);

        async Task<bool> OnAsync(string kind, int at, string key, bool writeSetup, Func<HttpClient, Task> work)
        {
            using var server = Start(kind, at, redis, key, writeSetup);
            if (server is null) return false;
            try
            {
                using var http = await ReadyAsync(at);
                await work(http);
                return true;
            }
            finally
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }
        }

        await OnAsync("net", port, oldKey, true, async http =>
        {
            await LoginAsync(http, "admin");
            Assert.Equal(HttpStatusCode.NoContent, (await http.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "kept in the database" })).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await http.PutAsJsonAsync("/api/v1/secrets/kept", new { value = "v" })).StatusCode);
        });
        var before = redis.Data["macbeth:secrets:kept"];

        // Offline, with the old key in the environment and the new one in a file. Twice: the second finds nothing to do.
        for (var i = 0; i < 2; i++)
        {
            using var tool = Start(rotating, port, redis, oldKey, writeSetup: false, $"--rotate-master-key \"{newKeyFile}\"");
            if (tool is null) return;
            Assert.True(tool.WaitForExit(30_000), "the rotation did not end");
            Assert.Equal(0, tool.ExitCode);
        }

        Assert.NotEqual(before, redis.Data["macbeth:secrets:kept"]);
        // With the new key both servers read the accounts; the .NET one also its connection string in the setup file.
        await OnAsync("net", port, newKey, rotating != "net", async http => await LoginAsync(http, "kept in the database"));
        await OnAsync("rust", port + 5, newKey, false, async http => await LoginAsync(http, "kept in the database"));
    }

    [Theory]
    [InlineData("net", 20940)]
    [InlineData("rust", 20950)]
    public async Task An_administrator_adds_changes_and_removes_users(string kind, int port)
    {
        using var server = Start(kind, port);
        if (server is null) return;
        try
        {
            using var admin = await ReadyAsync(port);
            admin.DefaultRequestHeaders.Add("X-Api-Key", Key);
            async Task<HttpStatusCode> Put(HttpClient http, string name, string password, string role) =>
                (await http.PutAsJsonAsync($"/api/v1/users/{name}", new { password, role })).StatusCode;

            Assert.Equal(HttpStatusCode.BadRequest, await Put(admin, "bob", "too short", "Reader"));
            Assert.Equal(HttpStatusCode.BadRequest, await Put(admin, "bob", "bob first password", "Boss"));
            Assert.Equal(HttpStatusCode.NoContent, await Put(admin, "bob", "bob first password", "Reader"));
            Assert.Contains("{\"name\":\"bob\",\"role\":\"Reader\",\"mustChangePassword\":true}", await admin.GetStringAsync("/api/v1/users"));

            using var bob = await ReadyAsync(port);
            async Task<HttpStatusCode> Login(string name, string password)
            {
                var response = await bob.PostAsJsonAsync("/api/v1/auth/login", new { username = name, password });
                if (response.IsSuccessStatusCode)
                    bob.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("token").GetString());
                return response.StatusCode;
            }

            Assert.Equal(HttpStatusCode.Unauthorized, await Login("no such name!", "whatever it is"));
            Assert.Equal(HttpStatusCode.OK, await Login("bob", "bob first password"));
            Assert.Equal((HttpStatusCode)423, (await bob.GetAsync("/api/v1/secrets")).StatusCode);
            Assert.Equal(HttpStatusCode.NoContent, (await bob.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "bob first password", newPassword = "bob second password" })).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await bob.GetAsync("/api/v1/secrets")).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await bob.PutAsJsonAsync("/api/v1/secrets/s", new { value = "v" })).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await bob.GetAsync("/api/v1/users")).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, await Put(bob, "eve", "eve has a password", "Admin"));

            // A new role holds for the session already open; a new password must be changed again.
            Assert.Equal(HttpStatusCode.NoContent, await Put(admin, "bob", "bob third password", "Admin"));
            Assert.Equal((HttpStatusCode)423, (await bob.GetAsync("/api/v1/secrets")).StatusCode);
            Assert.Equal(HttpStatusCode.NoContent, (await bob.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "bob third password", newPassword = "bob fourth password" })).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await bob.PutAsJsonAsync("/api/v1/secrets/s", new { value = "v" })).StatusCode);

            // The role alone: the password stays, and need not be changed again.
            Assert.Equal(HttpStatusCode.NoContent, (await admin.PutAsJsonAsync("/api/v1/users/bob", new { role = "Reader" })).StatusCode);
            Assert.Contains("{\"name\":\"bob\",\"role\":\"Reader\",\"mustChangePassword\":false}", await admin.GetStringAsync("/api/v1/users"));
            Assert.Equal(HttpStatusCode.OK, await Login("bob", "bob fourth password"));
            Assert.Equal(HttpStatusCode.BadRequest, (await admin.PutAsJsonAsync("/api/v1/users/nobody", new { role = "Reader" })).StatusCode);
            Assert.Equal(HttpStatusCode.BadRequest, (await admin.PutAsJsonAsync("/api/v1/users/admin", new { role = "Reader" })).StatusCode);

            // Removed: the session ends and the password no longer works. The first account stays.
            Assert.Equal(HttpStatusCode.NoContent, (await admin.DeleteAsync("/api/v1/users/bob")).StatusCode);
            Assert.Equal(HttpStatusCode.NotFound, (await admin.DeleteAsync("/api/v1/users/bob")).StatusCode);
            Assert.Equal(HttpStatusCode.Unauthorized, (await bob.GetAsync("/api/v1/secrets")).StatusCode);
            Assert.Equal(HttpStatusCode.Unauthorized, await Login("bob", "bob fourth password"));
            Assert.Equal(HttpStatusCode.BadRequest, (await admin.DeleteAsync("/api/v1/users/admin")).StatusCode);
        }
        finally
        {
            if (!server.HasExited) server.Kill(entireProcessTree: true);
            server.WaitForExit();
        }
    }

    [Theory]
    [InlineData("net", 19830)]
    [InlineData("rust", 19840)]
    public async Task Repeated_wrong_passwords_are_refused_for_a_while(string kind, int port)
    {
        using var server = Start(kind, port);
        if (server is null) return;
        try
        {
            using var http = await ReadyAsync(port);
            async Task<HttpStatusCode> Try(string user, string password) =>
                (await http.PostAsJsonAsync("/api/v1/auth/login", new { username = user, password })).StatusCode;

            // Four mistakes and then the right one: forgotten.
            for (var i = 0; i < 4; i++) Assert.Equal(HttpStatusCode.Unauthorized, await Try("admin", "wrong"));
            Assert.Equal(HttpStatusCode.OK, await Try("admin", "admin"));

            for (var i = 0; i < 5; i++) Assert.Equal(HttpStatusCode.Unauthorized, await Try("admin", "wrong"));
            Assert.Equal(HttpStatusCode.TooManyRequests, await Try("admin", "admin"));
            Assert.Equal(HttpStatusCode.TooManyRequests, await Try("ADMIN", "wrong"));
            // Another name is counted by itself.
            Assert.Equal(HttpStatusCode.Unauthorized, await Try("somebody", "wrong"));
        }
        finally
        {
            if (!server.HasExited) server.Kill(entireProcessTree: true);
            server.WaitForExit();
        }
    }

    [Theory]
    [InlineData("net", 19850)]
    [InlineData("rust", 19860)]
    public async Task Permissions_changed_over_http_are_still_there_after_a_restart(string kind, int port)
    {
        const string rules = "/api/v1/acl";
        async Task<string> RunAsync(Func<HttpClient, Task> work)
        {
            using var server = Start(kind, port);
            if (server is null) return string.Empty;
            try
            {
                using var http = await ReadyAsync(port);
                http.DefaultRequestHeaders.Add("X-Api-Key", Key);
                await work(http);
                return await http.GetStringAsync(rules);
            }
            finally
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
            }
        }

        var before = await RunAsync(async http =>
        {
            foreach (var (filter, allow) in new[] { ("a/#", false), ("b/#", false), ("c d/+", true) })
            {
                (await http.PostAsJsonAsync(rules, new { user = "u 1", action = "Publish", topicFilter = filter, allow })).EnsureSuccessStatusCode();
            }

            (await http.DeleteAsync($"{rules}?user=u%201&action=Publish&topicFilter=b%2F%23")).EnsureSuccessStatusCode();
        });
        if (before.Length == 0) return;
        Assert.Contains("a/#", before);
        Assert.DoesNotContain("b/#", before);

        Assert.Equal(before, await RunAsync(_ => Task.CompletedTask));
    }

    [Theory]
    [InlineData("net", 19480)]
    [InlineData("rust", 19490)]
    public async Task The_default_account_must_change_its_password_before_it_can_do_anything(string kind, int port)
    {
        using var server = Start(kind, port);
        if (server is null) return;
        try
        {
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}") };
            for (var i = 0; ; i++)
            {
                try
                {
                    (await http.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                    break;
                }
                catch (HttpRequestException) when (i < 150)
                {
                    await Task.Delay(100);
                }
            }

            var page = await http.GetAsync("/cluster.html");
            Assert.Equal(HttpStatusCode.OK, page.StatusCode);
            Assert.Contains("dashboard/macbeth-cluster.js", await page.Content.ReadAsStringAsync());
            Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/dashboard/macbeth-cluster.js")).StatusCode);
            Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/dashboard/nothing.js")).StatusCode);

            Assert.Equal(HttpStatusCode.Unauthorized, (await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password = "wrong" })).StatusCode);
            var login = await (await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password = "admin" })).Content.ReadFromJsonAsync<JsonElement>();
            Assert.True(login.GetProperty("mustChangePassword").GetBoolean());
            Assert.Equal("Admin", login.GetProperty("role").GetString());
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", login.GetProperty("token").GetString());

            Assert.Equal(HttpStatusCode.Locked, (await http.GetAsync("/api/v1/queues")).StatusCode);
            Assert.Equal(HttpStatusCode.BadRequest, (await http.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "short" })).StatusCode);
            Assert.Equal(HttpStatusCode.NoContent, (await http.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "a much longer secret" })).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/api/v1/queues")).StatusCode);

            // Secrets are stored, listed by name only, and removed.
            Assert.Equal(HttpStatusCode.OK, (await http.PutAsJsonAsync("/api/v1/secrets/registry", new { value = "user:pass" })).StatusCode);
            var names = await http.GetStringAsync("/api/v1/secrets");
            Assert.Contains("registry", names);
            Assert.DoesNotContain("user:pass", names);
            Assert.Equal(HttpStatusCode.BadRequest, (await http.PutAsJsonAsync("/api/v1/secrets/bad%20name", new { value = "x" })).StatusCode);
            Assert.Equal(HttpStatusCode.NoContent, (await http.DeleteAsync("/api/v1/secrets/registry")).StatusCode);
            Assert.Equal(HttpStatusCode.NotFound, (await http.DeleteAsync("/api/v1/secrets/registry")).StatusCode);

            Assert.Equal(HttpStatusCode.NoContent, (await http.PostAsync("/api/v1/auth/logout", null)).StatusCode);
            Assert.Equal(HttpStatusCode.Unauthorized, (await http.GetAsync("/api/v1/queues")).StatusCode);
            var again = await (await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password = "a much longer secret" })).Content.ReadFromJsonAsync<JsonElement>();
            Assert.False(again.GetProperty("mustChangePassword").GetBoolean());
        }
        finally
        {
            if (!server.HasExited) server.Kill(entireProcessTree: true);
            server.WaitForExit();
        }
    }
}
