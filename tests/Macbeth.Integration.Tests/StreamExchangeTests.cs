using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;

namespace Macbeth.Integration.Tests;

/// <summary>What a stream shows of the messages sent to exchanges, on both servers. Build first: cargo build (in rust/).</summary>
public sealed class StreamExchangeTests : IDisposable
{
    private const string Key = "stream-exchange-test-key";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-streamx-").FullName;
    private Process? _server;

    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "..", "..", "..", "..", "..", "rust", "target", "debug", OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    public void Dispose()
    {
        if (_server is { HasExited: false }) _server.Kill(entireProcessTree: true);
        _server?.WaitForExit();
        try { Directory.Delete(_root, recursive: true); } catch { /* files still closing */ }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_stream_without_rules_does_not_show_what_went_to_an_exchange(string kind)
    {
        var web = FreePort();
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.Environment["Macbeth__DataDirectory"] = _root;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
        }
        else
        {
            if (!File.Exists(RustServer)) return;
            File.WriteAllText(Path.Combine(_root, "key"), Key);
            start = new ProcessStartInfo(RustServer, $"--data \"{Path.Combine(_root, "data")}\" --port {FreePort()} --mqtt-port 0 --http-port {web} --api-key-file \"{Path.Combine(_root, "key")}\"");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        _server = Process.Start(start)!;

        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{web}/api/v1/") };
        http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        var started = Stopwatch.StartNew();
        while (true)
        {
            try { (await http.GetAsync("health")).EnsureSuccessStatusCode(); break; }
            catch (HttpRequestException) when (started.Elapsed < TimeSpan.FromSeconds(30)) { await Task.Delay(100); }
        }

        async Task Post(string path, object body)
        {
            var response = await http.PostAsJsonAsync(path, body);
            Assert.True(response.IsSuccessStatusCode, $"{path}: {(int)response.StatusCode} {await response.Content.ReadAsStringAsync()}");
        }

        await Post("streams", new { name = "everything" });
        await Post("queues", new { name = "routed", rules = new[] { new { type = "Direct", pattern = "nothing/else" } } });
        await Post("exchanges", new { name = "ex", type = "Direct" });
        await Post("exchanges/ex/bindings", new { queue = "routed", pattern = "orders" });
        await Post("exchanges/ex/messages", new { routingKey = "orders", payload = "through-the-exchange" });
        await Post("messages", new { topic = "plain/topic", payload = "published" });

        var read = await http.GetStringAsync("streams/everything/read?group=g&max=10");
        Assert.Contains("published", read);
        Assert.DoesNotContain("$x/", read);
        Assert.DoesNotContain("through-the-exchange", read);
    }
}
