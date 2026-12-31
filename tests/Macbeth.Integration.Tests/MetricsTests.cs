using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text;
using Macbeth.Core.Security;

namespace Macbeth.Integration.Tests;

/// <summary>Disk use and partition lag among the metrics, on both servers. Build first: cargo build (in rust/).</summary>
public sealed class MetricsTests : IDisposable
{
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "..", "..", "..", "..", "..", "rust", "target", "debug", OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private const string Key = "metrics-test-key";
    private const string Token = "metrics-test-token";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-metrics-").FullName;
    private readonly List<TcpClient> _clients = [];
    private Process? _server;

    public void Dispose()
    {
        foreach (var client in _clients) client.Dispose();
        if (_server is { HasExited: false }) _server.Kill(entireProcessTree: true);
        _server?.WaitForExit();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed record Connection(StreamReader Reader, StreamWriter Writer)
    {
        public async Task<string> SendAsync(params string[] lines)
        {
            foreach (var line in lines) await Writer.WriteLineAsync(line);
            return await Reader.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(10)) ?? "(closed)";
        }

        public async Task<List<string>> ListAsync(string line)
        {
            var found = new List<string> { await SendAsync(line) };
            while (found[^1] != "END" && !found[^1].StartsWith("ERR", StringComparison.Ordinal))
                found.Add(await Reader.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(10)) ?? "END");
            return found;
        }
    }

    private async Task<Connection> ConnectAsync(int port)
    {
        var client = new TcpClient();
        _clients.Add(client);
        var started = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await client.ConnectAsync(IPAddress.Loopback, port);
                var stream = client.GetStream();
                return new Connection(new StreamReader(stream, Encoding.UTF8), new StreamWriter(stream, new UTF8Encoding(false)) { AutoFlush = true, NewLine = "\n" });
            }
            catch (SocketException) when (started.Elapsed < TimeSpan.FromSeconds(20))
            {
                await Task.Delay(100);
            }
        }
    }

    private static string B64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Metrics_say_how_much_disk_is_used_and_how_far_behind_each_group_is(string kind)
    {
        var port = FreePort();
        var web = FreePort();
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.Environment["Macbeth__DataDirectory"] = _root;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Line__Port"] = port.ToString();
        }
        else
        {
            if (!File.Exists(RustServer)) return;
            File.WriteAllText(Path.Combine(_root, "key"), Key);
            start = new ProcessStartInfo(RustServer, $"--data \"{Path.Combine(_root, "data")}\" --port {port} --mqtt-port 0 --http-port {web} --api-key-file \"{Path.Combine(_root, "key")}\"");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        _server = Process.Start(start)!;

        var line = await ConnectAsync(port);
        Assert.StartsWith("OK", await line.SendAsync("QCREATE jobs 1 30000"));
        Assert.StartsWith("OK", await line.SendAsync($"QPUB jobs t/x {B64("fails")}"));
        var lease = await line.SendAsync("QDEQ jobs 1");
        Assert.StartsWith("L ", lease);
        Assert.Equal("END", await line.Reader.ReadLineAsync());
        Assert.Equal("OK 1", await line.SendAsync($"QNACK jobs {lease.Split(' ')[1]}"));
        Assert.StartsWith("OK", await line.SendAsync("PCREATE orders 2"));
        Assert.StartsWith("OK", await line.SendAsync($"PPUB orders - {B64("one")}"));
        Assert.StartsWith("OK", await line.SendAsync($"PPUB orders - {B64("two")}"));
        Assert.StartsWith("OK", await line.SendAsync($"PPUB orders - {B64("three")}"));
        Assert.StartsWith("OK", await line.SendAsync("PJOIN orders billing me"));
        Assert.StartsWith("OK", await line.SendAsync($"PUB t/x {B64("main log")}"));

        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{web}/api/v1/") };
        http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        var text = string.Empty;
        var started = Stopwatch.StartNew();
        while (true)
        {
            try { text = await http.GetStringAsync("metrics"); break; }
            catch (HttpRequestException) when (started.Elapsed < TimeSpan.FromSeconds(20)) { await Task.Delay(100); }
        }

        long Value(string name) => long.Parse(Assert.Single(text.Split('\n'), l => l.StartsWith(name + " ", StringComparison.Ordinal))[(name.Length + 1)..]);
        Assert.Equal(1, Value("macbeth_queue_dead{queue=\"jobs\"}"));
        Assert.True(Value("macbeth_log_bytes") > 0, text);
        Assert.True(Value("macbeth_partitioned_bytes{topic=\"orders\"}") > 0, text);
        Assert.Equal(3, Value("macbeth_partition_lag{topic=\"orders\",group=\"billing\"}"));
    }
}
