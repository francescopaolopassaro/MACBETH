using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace Macbeth.Integration.Tests;

/// <summary>
/// Compaction of the main log on a schedule, on both servers. What it left is read back through a stream. The Rust
/// cases return without running when macbeth-server has not been built.
/// </summary>
public sealed class CompactionScheduleTests : IDisposable
{
    private const string Key = "compaction-test-admin-key-0123456789";
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug",
        OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-compaction-").FullName;
    private Process? _process;
    private HttpClient? _http;

    public void Dispose()
    {
        _http?.Dispose();
        if (_process is not null)
        {
            if (!_process.HasExited) _process.Kill(entireProcessTree: true);
            _process.WaitForExit();
            _process.Dispose();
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

    /// <summary><paramref name="interval"/> null: the setting is not given.</summary>
    private async Task<bool> StartAsync(string kind, int? interval, int? retentionCheck = null)
    {
        var port = FreePort();
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{port}");
            start.Environment["Macbeth__DataDirectory"] = _root;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            if (interval is not null) start.Environment["Macbeth__Log__CompactionIntervalSeconds"] = interval.ToString();
            if (retentionCheck is not null) start.Environment["Macbeth__Log__RetentionCheckSeconds"] = retentionCheck.ToString();
        }
        else
        {
            if (!File.Exists(RustServer)) return false;
            File.WriteAllText(Path.Combine(_root, "key"), Key);
            var arguments = $"--data \"{Path.Combine(_root, "data")}\" --port {FreePort()} --mqtt-port 0 --http-port {port} --api-key-file \"{Path.Combine(_root, "key")}\"";
            if (interval is not null) arguments += $" --compaction-interval-seconds {interval}";
            if (retentionCheck is not null) arguments += $" --retention-check-seconds {retentionCheck}";
            start = new ProcessStartInfo(RustServer, arguments);
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        _process = Process.Start(start)!;
        _http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}/api/v1/") };
        _http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        for (var clock = Stopwatch.StartNew(); ;)
        {
            try
            {
                await _http.GetAsync("health");
                return true;
            }
            catch (HttpRequestException)
            {
                Assert.False(_process.HasExited, $"the {kind} server stopped");
                Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), $"the {kind} server did not start");
                await Task.Delay(100);
            }
        }
    }

    private async Task PublishAsync()
    {
        (await _http!.PostAsJsonAsync("streams", new { name = "all", rules = new[] { new { type = "Topic", pattern = "c/#" } } })).EnsureSuccessStatusCode();
        foreach (var (key, payload) in new[] { ("a", "a1"), ("b", "b1"), ("a", "a2"), ("a", "a3") })
        {
            (await _http.PostAsJsonAsync("messages", new { topic = "c/x", payload, key })).EnsureSuccessStatusCode();
        }
    }

    private int _group;

    private async Task<string> ReadAsync()
    {
        var read = await _http!.GetFromJsonAsync<JsonElement>($"streams/all/read?group=g{_group++}&max=100");
        return string.Join(',', read.GetProperty("records").EnumerateArray().Select(r => r.GetProperty("payload").GetString()));
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_log_is_compacted_on_its_own_interval(string kind)
    {
        // The retention check is far off: only the compaction interval can do it.
        if (!await StartAsync(kind, interval: 1, retentionCheck: 3600)) return;
        await PublishAsync();
        for (var clock = Stopwatch.StartNew(); await ReadAsync() != "b1,a3";)
        {
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(10), "not compacted: " + await ReadAsync());
            await Task.Delay(300);
        }
    }

    // Without the setting each server does what it did before: .NET compacts with the retention check, Rust does not.
    [Theory]
    [InlineData("net", null, "b1,a3")]
    [InlineData("net", 0, "a1,b1,a2,a3")]
    [InlineData("rust", null, "a1,b1,a2,a3")]
    [InlineData("rust", 0, "a1,b1,a2,a3")]
    public async Task Without_an_interval_and_with_0_the_behaviour_is_the_stated_one(string kind, int? interval, string left)
    {
        if (!await StartAsync(kind, interval, retentionCheck: 1)) return;
        await PublishAsync();
        await Task.Delay(2500);
        Assert.Equal(left, await ReadAsync());
    }
}
