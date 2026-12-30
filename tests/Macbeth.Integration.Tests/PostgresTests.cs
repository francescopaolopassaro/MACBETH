using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Setup;
using Npgsql;

namespace Macbeth.Integration.Tests;

/// <summary>
/// PostgreSQL as the database a customer chooses in place of Redis, on the two servers as they are run. These run only
/// against a real database: set MACBETH_TEST_POSTGRES to a connection string of a user that may create databases, for
/// example <c>Host=127.0.0.1;Port=5432;Username=postgres;Password=...;Database=postgres</c>. Each test makes its own
/// database and drops it. Build first: cargo build (in rust/) for the Rust side.
/// </summary>
public sealed class PostgresTests : IAsyncLifetime
{
    private static readonly string? Server = Environment.GetEnvironmentVariable("MACBETH_TEST_POSTGRES");
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug", "macbeth-server.exe"));

    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-postgres-").FullName;
    private readonly string _database = "macbeth_test_" + Guid.NewGuid().ToString("N")[..16];
    private readonly List<Process> _processes = [];
    private readonly List<string> _output = [];
    private string _connection = string.Empty;

    private static bool Skip => string.IsNullOrWhiteSpace(Server) || !File.Exists(RustServer);

    public async Task InitializeAsync()
    {
        if (Skip) return;
        await AdminAsync($"CREATE DATABASE {_database}");
        _connection = new NpgsqlConnectionStringBuilder(Server) { Database = _database }.ConnectionString;
    }

    public async Task DisposeAsync()
    {
        foreach (var process in _processes)
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
            process.Dispose();
        }

        if (!Skip)
        {
            NpgsqlConnection.ClearAllPools();
            await AdminAsync($"DROP DATABASE IF EXISTS {_database} WITH (FORCE)");
        }

        Directory.Delete(_root, recursive: true);
    }

    private static async Task AdminAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(Server);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<List<string>> ColumnAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(_connection);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var values = new List<string>();
        while (await reader.ReadAsync()) values.Add(reader.GetValue(0).ToString()!);
        return values;
    }

    private Process Run(ProcessStartInfo start)
    {
        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        start.WorkingDirectory = _root;
        start.Environment.Remove("MACBETH_MASTER_KEY");
        var capture = !start.RedirectStandardOutput;
        start.RedirectStandardOutput = true;
        start.RedirectStandardError = true;
        var process = Process.Start(start)!;
        _processes.Add(process);
        // Kept to say why when a server does not answer.
        process.ErrorDataReceived += (_, e) => Keep(e.Data);
        process.BeginErrorReadLine();
        if (capture)
        {
            process.OutputDataReceived += (_, e) => Keep(e.Data);
            process.BeginOutputReadLine();
        }

        return process;
    }

    private void Keep(string? line)
    {
        lock (_output) _output.Add(line ?? string.Empty);
    }

    private Process StartNet(int port)
    {
        var start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{port}");
        start.Environment["Macbeth__DataDirectory"] = _root;
        start.Environment["Macbeth__MqttPort"] = (port + 1).ToString();
        return Run(start);
    }

    private Process StartRust(int port, string options) =>
        Run(new ProcessStartInfo(RustServer, $"--data \"{Path.Combine(_root, "rust-data")}\" --port {port + 2} --mqtt-port 0 --http-port {port} {options}"));

    private string SetupOptions => $"--setup-file \"{Path.Combine(_root, SetupStore.FileName)}\"";

    private async Task<HttpClient> ReadyAsync(int port, string key)
    {
        var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}") };
        http.DefaultRequestHeaders.Add("X-Api-Key", key);
        var started = Stopwatch.StartNew();
        for (; ; )
        {
            try
            {
                var health = await http.GetAsync("/api/v1/health");
                if (health.IsSuccessStatusCode) return http;
                if (started.Elapsed > TimeSpan.FromSeconds(30)) Assert.Fail($"{port}: {health.StatusCode}\n{string.Join('\n', _output.ToArray())}");
            }
            catch (HttpRequestException e)
            {
                if (started.Elapsed > TimeSpan.FromSeconds(30)) Assert.Fail($"{port}: {e.Message}\n{string.Join('\n', _output.ToArray())}");
            }

            await Task.Delay(100);
        }
    }

    /// <summary>The setup made by the wizard of one server; returns the admin key it printed once.</summary>
    private async Task<string> SetupAsync(string wizard)
    {
        string output;
        if (wizard == "net")
        {
            var written = new StringWriter();
            await SetupWizard.RunAsync(new StringReader($"2\n{_connection}\n"), written, _root);
            output = written.ToString();
        }
        else
        {
            var start = new ProcessStartInfo(RustServer, $"--setup {SetupOptions}") { RedirectStandardInput = true, RedirectStandardOutput = true };
            var process = Run(start);
            await process.StandardInput.WriteAsync($"2\n{_connection}\n");
            process.StandardInput.Close();
            output = await process.StandardOutput.ReadToEndAsync().WaitAsync(TimeSpan.FromSeconds(30));
            await process.WaitForExitAsync();
            Assert.Equal(0, process.ExitCode);
        }

        const string label = "Admin API key (shown once, store it now): ";
        var at = output.IndexOf(label, StringComparison.Ordinal);
        Assert.True(at >= 0, output);
        return output[(at + label.Length)..].Split('\n')[0].Trim();
    }

    private static async Task<HttpClient> LoginAsync(int port, string password)
    {
        var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}") };
        var response = await http.PostAsJsonAsync("/api/v1/auth/login", new { username = "admin", password });
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var login = await response.Content.ReadFromJsonAsync<JsonElement>();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", login.GetProperty("token").GetString());
        return http;
    }

    private static async Task<string> PostAsync(HttpClient http, string path, object body) =>
        await (await http.PostAsJsonAsync(path, body)).Content.ReadAsStringAsync();

    [Theory]
    [InlineData("net", 19540)]
    [InlineData("rust", 19550)]
    public async Task The_two_servers_share_one_database_set_up_by_either_wizard(string wizard, int ports)
    {
        if (Skip) return;
        var key = await SetupAsync(wizard);
        // The connection string is in the file, but not in clear.
        Assert.DoesNotContain("Password", File.ReadAllText(Path.Combine(_root, SetupStore.FileName)));

        // The one whose wizard it was starts first and makes what the other then finds.
        int netPort = ports, rustPort = ports + 5;
        if (wizard == "net") StartNet(netPort); else StartRust(rustPort, SetupOptions);
        using var starter = await ReadyAsync(wizard == "net" ? netPort : rustPort, key);
        if (wizard == "net") StartRust(rustPort, SetupOptions); else StartNet(netPort);
        using var net = await ReadyAsync(netPort, key);
        using var rust = await ReadyAsync(rustPort, key);

        // Accounts: a password changed on one is the password on the other.
        using (var admin = await LoginAsync(netPort, "admin"))
        {
            Assert.Equal(HttpStatusCode.NoContent, (await admin.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "admin", newPassword = "kept in postgresql" })).StatusCode);
        }

        using (var admin = await LoginAsync(rustPort, "kept in postgresql"))
        {
            Assert.Equal(HttpStatusCode.NoContent, (await admin.PostAsJsonAsync("/api/v1/auth/password", new { currentPassword = "kept in postgresql", newPassword = "changed by the rust one" })).StatusCode);
        }

        using (await LoginAsync(netPort, "changed by the rust one")) { }

        // Secrets: encrypted in the table, the same list on both, removed for both.
        Assert.Equal(HttpStatusCode.OK, (await net.PutAsJsonAsync("/api/v1/secrets/from-net", new { value = "n-value" })).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await rust.PutAsJsonAsync("/api/v1/secrets/from-rust", new { value = "r-value" })).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await rust.PutAsJsonAsync("/api/v1/secrets/from-rust", new { value = "r-again" })).StatusCode);
        var names = await net.GetStringAsync("/api/v1/secrets");
        Assert.Equal(names, await rust.GetStringAsync("/api/v1/secrets"));
        Assert.Contains("from-net", names);
        Assert.Contains("from-rust", names);
        var stored = await ColumnAsync("SELECT \"Value\" FROM macbeth_secrets");
        Assert.NotEmpty(stored);
        Assert.DoesNotContain(stored, v => v.Contains("value", StringComparison.Ordinal) || v.Contains("PasswordHash", StringComparison.Ordinal));
        Assert.Equal(HttpStatusCode.NoContent, (await rust.DeleteAsync("/api/v1/secrets/from-net")).StatusCode);
        Assert.DoesNotContain("from-net", await net.GetStringAsync("/api/v1/secrets"));

        // Tenant state.
        (await net.PostAsJsonAsync("/api/v1/state/presence/d1", new { tenant = "acme", ttlSeconds = 60 })).EnsureSuccessStatusCode();
        Assert.Contains("\"online\":true", await rust.GetStringAsync("/api/v1/state/presence/d1?tenant=acme"));
        Assert.Contains("\"online\":false", await rust.GetStringAsync("/api/v1/state/presence/d1?tenant=other"));
        (await rust.DeleteAsync("/api/v1/state/presence/d1?tenant=acme")).EnsureSuccessStatusCode();
        Assert.Contains("\"online\":false", await net.GetStringAsync("/api/v1/state/presence/d1?tenant=acme"));

        Assert.Contains("\"first\":true", await PostAsync(rust, "/api/v1/state/dedup", new { tenant = "acme", key = "m" }));
        Assert.Contains("\"first\":false", await PostAsync(net, "/api/v1/state/dedup", new { tenant = "acme", key = "m" }));

        (await net.PutAsJsonAsync("/api/v1/state/shadow/d1/reported", new { tenant = "acme", json = "1" })).EnsureSuccessStatusCode();
        (await rust.PutAsJsonAsync("/api/v1/state/shadow/d1/desired", new { tenant = "acme", json = "2" })).EnsureSuccessStatusCode();
        var shadow = await net.GetStringAsync("/api/v1/state/shadow/d1?tenant=acme");
        Assert.Equal(shadow, await rust.GetStringAsync("/api/v1/state/shadow/d1?tenant=acme"));
        Assert.Contains("\"version\":2", shadow);
        Assert.Equal(HttpStatusCode.NotFound, (await rust.GetAsync("/api/v1/state/shadow/none?tenant=acme")).StatusCode);

        // A limit holds when both are asked at once: exactly that many calls pass.
        var limited = new { tenant = "acme", key = "api", limit = 20, windowSeconds = 60 };
        var calls = await Task.WhenAll(Enumerable.Range(0, 60).Select(i => (i % 2 == 0 ? net : rust).PostAsJsonAsync("/api/v1/state/ratelimit", limited)));
        Assert.Equal(20, calls.Count(c => c.StatusCode == HttpStatusCode.OK));
        Assert.Equal(40, calls.Count(c => c.StatusCode == HttpStatusCode.TooManyRequests));

        // Times run out.
        var brief = new { tenant = "acme", key = "brief", limit = 1, windowSeconds = 1 };
        foreach (var server in new[] { net, rust })
        {
            (await server.PostAsJsonAsync("/api/v1/state/presence/d2", new { tenant = "acme", ttlSeconds = 1 })).EnsureSuccessStatusCode();
            Assert.Contains("\"first\":true", await PostAsync(server, "/api/v1/state/dedup", new { tenant = "acme", key = "short", ttlSeconds = 1 }));
            Assert.Equal(HttpStatusCode.OK, (await server.PostAsJsonAsync("/api/v1/state/ratelimit", brief)).StatusCode);
            await Task.Delay(1300);
            Assert.Contains("\"online\":false", await server.GetStringAsync("/api/v1/state/presence/d2?tenant=acme"));
            Assert.Contains("\"first\":true", await PostAsync(server, "/api/v1/state/dedup", new { tenant = "acme", key = "short", ttlSeconds = 1 }));
            Assert.Equal(HttpStatusCode.OK, (await server.PostAsJsonAsync("/api/v1/state/ratelimit", brief)).StatusCode);
            await Task.Delay(1300);
        }

        // The database closes every connection, as in a restart: both open them again at the first request.
        await AdminAsync($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{_database}'");
        foreach (var server in new[] { net, rust })
        {
            var after = await server.PostAsJsonAsync("/api/v1/state/dedup", new { tenant = "acme", key = $"after-{server.BaseAddress!.Port}" });
            Assert.Equal(HttpStatusCode.OK, after.StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await server.GetAsync("/api/v1/secrets")).StatusCode);
        }
    }

    [Fact]
    public async Task The_rust_server_checks_the_certificate_of_the_database()
    {
        if (Skip) return;
        var ssl = await ColumnAsync("SHOW ssl");
        if (ssl[0] != "on") return; // the database of this run has no TLS

        var fixtures = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "fixtures", "tls"));
        var file = Path.Combine(_root, "postgres");
        // The certificate of the tests names this host only.
        File.WriteAllText(file, new NpgsqlConnectionStringBuilder(_connection) { Host = "localhost" }.ConnectionString);
        File.WriteAllText(Path.Combine(_root, "master"), Convert.ToBase64String(AesGcmProtector.GenerateKey()));
        File.WriteAllText(Path.Combine(_root, "admin"), "postgres-test-key-0123456789");
        var options = $"--api-key-file \"{Path.Combine(_root, "admin")}\" --master-key-file \"{Path.Combine(_root, "master")}\" --secrets-postgres-file \"{file}\" --state-postgres-file \"{file}\"";

        StartRust(19560, $"{options} --postgres-ca \"{Path.Combine(fixtures, "ca.pem")}\"");
        using var http = await ReadyAsync(19560, "postgres-test-key-0123456789");
        Assert.Equal(HttpStatusCode.OK, (await http.PutAsJsonAsync("/api/v1/secrets/over-tls", new { value = "v" })).StatusCode);
        var encrypted = await ColumnAsync($"SELECT bool_and(s.ssl) FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.datname = '{_database}' AND a.application_name = ''  AND a.pid <> pg_backend_pid()");
        Assert.Equal("True", encrypted[0]);

        // An authority that did not sign it: the server does not start.
        var refused = StartRust(19570, $"{options} --postgres-ca \"{Path.Combine(fixtures, "client.pem")}\"");
        await refused.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
        Assert.NotEqual(0, refused.ExitCode);
    }
}
