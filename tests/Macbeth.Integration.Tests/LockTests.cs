using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Macbeth.Sdk;
using Npgsql;

namespace Macbeth.Integration.Tests;

/// <summary>
/// Distributed locks over HTTP, the same on both servers. The shared cases need a database:
/// MACBETH_TEST_REDIS (host:port) and MACBETH_TEST_POSTGRES (a connection string that may create databases).
/// The Rust cases return without running when macbeth-server has not been built.
/// </summary>
public sealed class LockTests : IDisposable
{
    private const string Key = "lock-test-admin-key-0123456789";
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug",
        OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-locks-").FullName;
    private readonly List<Process> _processes = [];
    private readonly List<HttpClient> _clients = [];

    public void Dispose()
    {
        _clients.ForEach(c => c.Dispose());
        foreach (var process in _processes)
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
            process.Dispose();
        }

        Directory.Delete(_root, recursive: true);
    }

    private static int FreePort()
    {
        var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>Starts a server with the state in memory, in Redis or in PostgreSQL. Null without the Rust binary.</summary>
    private async Task<HttpClient?> StartAsync(string kind, string? redis = null, string? postgres = null, bool clustered = false, (int Index, int[] Raft)? node = null, int linePort = 0)
    {
        var port = FreePort();
        var data = Path.Combine(_root, kind + port);
        Directory.CreateDirectory(data);
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{port}");
            start.Environment["Macbeth__DataDirectory"] = data;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            if (linePort > 0) start.Environment["Macbeth__Line__Port"] = linePort.ToString();
            if (redis is not null) start.Environment["ConnectionStrings__redis"] = redis;
            if (postgres is not null) start.Environment["ConnectionStrings__postgres"] = postgres;
            if (clustered)
            {
                start.Environment["Macbeth__Cluster__NodeId"] = "n0";
                start.Environment["Macbeth__Cluster__Listen"] = "127.0.0.1:" + FreePort();
                start.Environment["Macbeth__Cluster__Peers__n1"] = "127.0.0.1:" + FreePort();
                start.Environment["Macbeth__Cluster__Token"] = "lock-cluster-token-0123456789";
            }

            if (node is var (index, raft))
            {
                start.Environment["Macbeth__Cluster__NodeId"] = "n" + index;
                start.Environment["Macbeth__Cluster__Listen"] = "127.0.0.1:" + raft[index];
                foreach (var other in Enumerable.Range(0, raft.Length).Where(o => o != index))
                {
                    start.Environment["Macbeth__Cluster__Peers__n" + other] = "127.0.0.1:" + raft[other];
                }

                start.Environment["Macbeth__Cluster__Token"] = "lock-cluster-token-0123456789";
            }
        }
        else
        {
            if (!File.Exists(RustServer)) return null;
            File.WriteAllText(Path.Combine(data, "key"), Key);
            var arguments = $"--data \"{Path.Combine(data, "data")}\" --port {(linePort > 0 ? linePort : FreePort())} --mqtt-port 0 --http-port {port} --api-key-file \"{Path.Combine(data, "key")}\"";
            if (redis is not null) arguments += $" --state-redis {redis}";
            if (postgres is not null)
            {
                File.WriteAllText(Path.Combine(data, "postgres"), postgres);
                arguments += $" --state-postgres-file \"{Path.Combine(data, "postgres")}\"";
            }

            if (clustered) arguments += $" --cluster-id n0 --cluster-listen 127.0.0.1:{FreePort()} --cluster-peer n1=127.0.0.1:{FreePort()}";
            if (node is var (index, raft))
            {
                arguments += $" --cluster-id n{index} --cluster-listen 127.0.0.1:{raft[index]} " + string.Join(' ',
                    Enumerable.Range(0, raft.Length).Where(o => o != index).Select(o => $"--cluster-peer n{o}=127.0.0.1:{raft[o]}"));
            }

            start = new ProcessStartInfo(RustServer, arguments);
            if (clustered || node is not null) start.Environment["MACBETH_CLUSTER_TOKEN"] = "lock-cluster-token-0123456789";
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        var process = Process.Start(start)!;
        _processes.Add(process);
        var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}/api/v1/state/locks/") };
        http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        _clients.Add(http);
        for (var clock = Stopwatch.StartNew(); ;)
        {
            try
            {
                await http.GetAsync("ready?tenant=probe");
                return http;
            }
            catch (HttpRequestException)
            {
                Assert.False(process.HasExited, $"the {kind} server stopped");
                Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), $"the {kind} server did not start");
                await Task.Delay(100);
            }
        }
    }

    private static async Task<(HttpStatusCode Status, JsonElement Body)> ReadAsync(HttpResponseMessage response)
    {
        var text = await response.Content.ReadAsStringAsync();
        return (response.StatusCode, text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone());
    }

    private static async Task<(HttpStatusCode Status, JsonElement Body)> LockAsync(HttpClient http, string name, string owner, int ttl = 30, string tenant = "acme") =>
        await ReadAsync(await http.PostAsJsonAsync(name, new { tenant, owner, ttlSeconds = ttl }));

    private static async Task<(HttpStatusCode Status, JsonElement Body)> UnlockAsync(HttpClient http, string name, string owner) =>
        await ReadAsync(await http.DeleteAsync($"{name}?tenant=acme&owner={owner}"));

    private static async Task<(HttpStatusCode Status, JsonElement Body)> HolderAsync(HttpClient http, string name) =>
        await ReadAsync(await http.GetAsync($"{name}?tenant=acme"));

    /// <summary>Mutual exclusion, renewal, release, expiry and the fencing token; <paramref name="b"/> may be another server.</summary>
    private static async Task ScenarioAsync(HttpClient a, HttpClient b)
    {
        var taken = await LockAsync(a, "job", "one");
        Assert.Equal(HttpStatusCode.OK, taken.Status);
        Assert.True(taken.Body.GetProperty("acquired").GetBoolean());
        var token = taken.Body.GetProperty("token").GetInt64();
        Assert.True(token > 0);

        var refused = await LockAsync(b, "job", "two");
        Assert.Equal(HttpStatusCode.Conflict, refused.Status);
        Assert.False(refused.Body.GetProperty("acquired").GetBoolean());

        var renewed = await LockAsync(b, "job", "one");
        Assert.Equal(HttpStatusCode.OK, renewed.Status);
        Assert.Equal(token, renewed.Body.GetProperty("token").GetInt64());

        var holder = await HolderAsync(b, "job");
        Assert.True(holder.Body.GetProperty("held").GetBoolean());
        Assert.Equal("one", holder.Body.GetProperty("owner").GetString());
        Assert.Equal(token, holder.Body.GetProperty("token").GetInt64());

        // Another tenant has its own locks.
        Assert.Equal(HttpStatusCode.OK, (await LockAsync(b, "job", "two", tenant: "other")).Status);

        Assert.Equal(HttpStatusCode.Conflict, (await UnlockAsync(b, "job", "two")).Status);
        Assert.Equal(HttpStatusCode.OK, (await UnlockAsync(b, "job", "one")).Status);
        Assert.Equal(HttpStatusCode.Conflict, (await UnlockAsync(a, "job", "one")).Status);
        Assert.False((await HolderAsync(a, "job")).Body.GetProperty("held").GetBoolean());

        var next = (await LockAsync(b, "job", "two", ttl: 1)).Body.GetProperty("token").GetInt64();
        Assert.True(next > token, $"the token grows: {token} then {next}");
        await Task.Delay(1300);
        Assert.False((await HolderAsync(a, "job")).Body.GetProperty("held").GetBoolean());
        Assert.Equal(HttpStatusCode.Conflict, (await UnlockAsync(a, "job", "two")).Status);
        var after = (await LockAsync(a, "job", "three")).Body.GetProperty("token").GetInt64();
        Assert.True(after > next, $"the token grows after an expiry: {next} then {after}");

        Assert.Equal(HttpStatusCode.BadRequest, (await LockAsync(a, "job", "")).Status);
        Assert.Equal(HttpStatusCode.BadRequest, (await LockAsync(a, "job", "one", ttl: 0)).Status);

        // Many at once, one winner.
        var calls = await Task.WhenAll(Enumerable.Range(0, 20).Select(i => LockAsync(i % 2 == 0 ? a : b, "race", "w" + i)));
        Assert.Single(calls, c => c.Status == HttpStatusCode.OK);
        Assert.Equal(19, calls.Count(c => c.Status == HttpStatusCode.Conflict));
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Locks_in_memory(string kind)
    {
        if (await StartAsync(kind) is not { } http) return;
        await ScenarioAsync(http, http);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_cluster_node_does_not_give_locks_out_of_its_own_memory(string kind)
    {
        if (await StartAsync(kind, clustered: true) is not { } http) return;
        Assert.Equal(HttpStatusCode.ServiceUnavailable, (await LockAsync(http, "job", "one")).Status);
    }

    [Fact]
    public async Task Both_servers_share_locks_in_redis()
    {
        var redis = Environment.GetEnvironmentVariable("MACBETH_TEST_REDIS");
        if (string.IsNullOrWhiteSpace(redis) || !File.Exists(RustServer)) return;
        var net = (await StartAsync("net", redis: redis))!;
        var rust = (await StartAsync("rust", redis: redis))!;
        // Keys of an earlier run would hold the locks: every run has its own tenant prefix in the database.
        using (var multiplexer = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(redis))
        {
            var db = multiplexer.GetDatabase();
            foreach (var key in new[] { "macbeth:acme:lock:job", "macbeth:acme:lock:race", "macbeth:other:lock:job" }) await db.KeyDeleteAsync(key);
        }

        await ScenarioAsync(net, rust);
        await UnlockAsync(net, "job", "three");
        await ScenarioCrossedAsync(rust, net);
    }

    [Fact]
    public async Task Both_servers_share_locks_in_postgresql()
    {
        var server = Environment.GetEnvironmentVariable("MACBETH_TEST_POSTGRES");
        if (string.IsNullOrWhiteSpace(server) || !File.Exists(RustServer)) return;
        var database = "macbeth_test_" + Guid.NewGuid().ToString("N")[..16];
        async Task AdminAsync(string sql)
        {
            await using var connection = new NpgsqlConnection(server);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }

        await AdminAsync($"CREATE DATABASE {database}");
        try
        {
            var connection = new NpgsqlConnectionStringBuilder(server) { Database = database }.ConnectionString;
            var net = (await StartAsync("net", postgres: connection))!;
            var rust = (await StartAsync("rust", postgres: connection))!;
            await ScenarioAsync(net, rust);
            await UnlockAsync(net, "job", "three");
            await ScenarioCrossedAsync(rust, net);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await AdminAsync($"DROP DATABASE IF EXISTS {database} WITH (FORCE)");
        }
    }

    private static async Task<(HttpStatusCode Status, JsonElement Body)> WaitForAsync(HttpClient http, string name, string owner, int waitMs) =>
        await ReadAsync(await http.PostAsJsonAsync(name, new { tenant = "acme", owner, ttlSeconds = 30, waitMs }));

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_caller_may_wait_and_is_served_in_turn(string kind)
    {
        if (await StartAsync(kind) is not { } http) return;
        Assert.Equal(HttpStatusCode.OK, (await LockAsync(http, "job", "one")).Status);

        var clock = Stopwatch.StartNew();
        Assert.Equal(HttpStatusCode.Conflict, (await WaitForAsync(http, "job", "impatient", 400)).Status);
        Assert.True(clock.ElapsedMilliseconds >= 390, $"gave up after {clock.ElapsedMilliseconds} ms");

        var second = WaitForAsync(http, "job", "two", 10_000);
        await Task.Delay(300);
        var third = WaitForAsync(http, "job", "three", 10_000);
        await Task.Delay(300);
        Assert.False(second.IsCompleted);
        Assert.Equal(HttpStatusCode.OK, (await UnlockAsync(http, "job", "one")).Status);
        Assert.Equal(HttpStatusCode.OK, (await second).Status);
        await Task.Delay(300);
        Assert.False(third.IsCompleted, "the one that came later still waits");
        Assert.Equal(HttpStatusCode.OK, (await UnlockAsync(http, "job", "two")).Status);
        Assert.Equal(HttpStatusCode.OK, (await third).Status);
        Assert.Equal(HttpStatusCode.BadRequest, (await WaitForAsync(http, "job", "four", 600_000)).Status);
    }

    /// <summary>Three nodes without a database: the locks are in the replicated log and outlive the leader.</summary>
    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_cluster_without_a_database_replicates_its_locks(string kind)
    {
        if (kind == "rust" && !File.Exists(RustServer)) return;
        var raft = Enumerable.Range(0, 3).Select(_ => FreePort()).ToArray();
        var nodes = new List<HttpClient>();
        for (var i = 0; i < 3; i++) nodes.Add((await StartAsync(kind, node: (i, raft)))!);

        async Task<(int Node, HttpResponseMessage Response)> OnLeaderAsync(Func<HttpClient, Task<HttpResponseMessage>> call, int without = -1)
        {
            for (var clock = Stopwatch.StartNew(); ; await Task.Delay(100))
            {
                for (var i = 0; i < 3; i++)
                {
                    if (i == without) continue;
                    var response = await call(nodes[i]);
                    if (response.StatusCode != HttpStatusCode.ServiceUnavailable) return (i, response);
                }

                Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), "no leader");
            }
        }

        var (leader, taken) = await OnLeaderAsync(h => h.PostAsJsonAsync("job", new { tenant = "acme", owner = "one", ttlSeconds = 120 }));
        var token = (await ReadAsync(taken)).Body.GetProperty("token").GetInt64();
        _processes[leader].Kill(entireProcessTree: true);
        _processes[leader].WaitForExit();

        var (next, refused) = await OnLeaderAsync(h => h.PostAsJsonAsync("job", new { tenant = "acme", owner = "two", ttlSeconds = 30 }), leader);
        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        var holder = (await ReadAsync(await nodes[next].GetAsync("job?tenant=acme"))).Body;
        Assert.Equal("one", holder.GetProperty("owner").GetString());
        Assert.Equal(token, holder.GetProperty("token").GetInt64());
        Assert.Equal(HttpStatusCode.OK, (await UnlockAsync(nodes[next], "job", "one")).Status);
        var after = (await LockAsync(nodes[next], "job", "two")).Body.GetProperty("token").GetInt64();
        Assert.True(after > token, $"the token grows with the new leader: {token} then {after}");
    }

    /// <summary>LOCK and UNLOCK of the line protocol, through the .NET SDK, and the HTTP API see the same locks.</summary>
    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_sdk_takes_renews_and_releases_locks(string kind)
    {
        var line = FreePort();
        if (await StartAsync(kind, linePort: line) is not { } http) return;
        await using var one = await MacbethRustClient.ConnectAsync("127.0.0.1", line);
        await using var two = await MacbethRustClient.ConnectAsync("127.0.0.1", line);

        long token;
        await using (var held = (await one.AcquireLockAsync("acme", "job", TimeSpan.FromMilliseconds(900)))!)
        {
            token = held.Token;
            await Task.Delay(2000); // longer than the time to live: it is renewed
            Assert.False(held.Lost.IsCancellationRequested);
            Assert.Null(await two.TryLockAsync("acme", "job", "two", TimeSpan.FromSeconds(5)));
            Assert.Equal(token, (await HolderAsync(http, "job")).Body.GetProperty("token").GetInt64());
            Assert.False(await two.UnlockAsync("acme", "job", "two"));
        }

        var next = await two.TryLockAsync("acme", "job", "two", TimeSpan.FromSeconds(30));
        Assert.True(next > token);
        var waiting = one.TryLockAsync("acme", "job", "one", TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(10));
        await Task.Delay(300);
        Assert.False(waiting.IsCompleted);
        Assert.True(await two.UnlockAsync("acme", "job", "two"));
        Assert.True(await waiting > next);
    }

    /// <summary>The other way round, on locks already used: the token goes on from where it was.</summary>
    private static async Task ScenarioCrossedAsync(HttpClient a, HttpClient b)
    {
        var first = await LockAsync(a, "job", "one");
        Assert.Equal(HttpStatusCode.OK, first.Status);
        Assert.Equal(HttpStatusCode.Conflict, (await LockAsync(b, "job", "two")).Status);
        Assert.Equal(HttpStatusCode.OK, (await UnlockAsync(b, "job", "one")).Status);
        var second = await LockAsync(b, "job", "two");
        Assert.True(second.Body.GetProperty("token").GetInt64() > first.Body.GetProperty("token").GetInt64());
    }
}
