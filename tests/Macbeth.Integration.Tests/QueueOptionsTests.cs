using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text;

namespace Macbeth.Integration.Tests;

/// <summary>Length limits, refusal when full and changing the options of a queue, on both servers.</summary>
public sealed class QueueOptionsTests : IDisposable
{
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "..", "..", "..", "..", "..", "rust", "target", "debug", OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private const string Key = "queue-options-test-key";
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-queue-options", Guid.NewGuid().ToString("N"));
    private readonly List<Process> _processes = [];
    private readonly List<TcpClient> _clients = [];
    private StreamReader _reader = null!;
    private StreamWriter _writer = null!;
    private HttpClient _http = null!;

    public void Dispose()
    {
        _http?.Dispose();
        foreach (var client in _clients) client.Dispose();
        foreach (var process in _processes) Stop(process);
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private static void Stop(Process process)
    {
        if (process.HasExited) return;
        process.Kill(entireProcessTree: true);
        process.WaitForExit();
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private async Task<bool> StartAsync(string kind)
    {
        var data = Path.Combine(_root, kind);
        Directory.CreateDirectory(data);
        var port = FreePort();
        var web = FreePort();
        var keyFile = Path.Combine(_root, "key");
        File.WriteAllText(keyFile, Key);
        _http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{web}/api/v1/") };
        _http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.Environment["Macbeth__DataDirectory"] = data;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Line__Port"] = port.ToString();
        }
        else
        {
            if (!File.Exists(RustServer)) return false;
            start = new ProcessStartInfo(RustServer, $"--data \"{data}\" --port {port} --mqtt-port 0 --http-port {web} --api-key-file \"{keyFile}\"");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        var process = Process.Start(start)!;
        _processes.Add(process);
        for (var clock = Stopwatch.StartNew(); ;)
        {
            var client = new TcpClient();
            try
            {
                await client.ConnectAsync("127.0.0.1", port);
                _clients.Add(client);
                _reader = new StreamReader(client.GetStream(), Encoding.ASCII);
                _writer = new StreamWriter(client.GetStream(), Encoding.ASCII) { NewLine = "\n", AutoFlush = true };
                return true;
            }
            catch (SocketException)
            {
                client.Dispose();
                Assert.False(process.HasExited, $"the {kind} server stopped");
                Assert.True(clock.Elapsed < TimeSpan.FromSeconds(30), $"the {kind} server did not start");
                await Task.Delay(100);
            }
        }
    }

    private async Task<string> AskAsync(string command)
    {
        await _writer.WriteLineAsync(command);
        return (await _reader.ReadLineAsync())!;
    }

    /// <summary>From "STATS ready=N delayed=N leased=N dead=N".</summary>
    private async Task<int> ReadyAsync(string queue) => int.Parse((await AskAsync($"QSTATS {queue}")).Split(' ')[1].Split('=')[1]);

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_full_queue_drops_or_refuses_and_its_options_change(string kind)
    {
        if (!await StartAsync(kind)) return;

        // The limit holds at once, also with nobody reading.
        Assert.Equal("OK created", await AskAsync("QCREATE drop 5 30000 max=2"));
        for (var i = 0; i < 4; i++) Assert.StartsWith("OK ", await AskAsync("QPUB drop t eA=="));
        Assert.Equal(2, await ReadyAsync("drop"));

        Assert.Equal("OK created", await AskAsync("QCREATE full 5 30000 max=2 overflow=reject"));
        Assert.StartsWith("OK ", await AskAsync("QPUB full t MQ=="));
        Assert.StartsWith("OK ", await AskAsync("QPUB full t Mg=="));
        Assert.Equal("ERR queue full", await AskAsync("QPUB full t Mw=="));
        Assert.Equal(2, await ReadyAsync("full"));

        // Changed on the living queue: the messages stay.
        Assert.Equal("OK", await AskAsync("QSET full 5 30000 max=3 overflow=reject"));
        Assert.StartsWith("OK ", await AskAsync("QPUB full t Mw=="));
        Assert.Equal("ERR queue full", await AskAsync("QPUB full t NA=="));
        Assert.Equal("ERR no such queue", await AskAsync("QSET missing 5 30000"));
        Assert.StartsWith("ERR", await AskAsync("QSET full 5 30000 overflow=reject")); // nothing to overflow

        // Kept across a restart.
        _clients[0].Dispose();
        Stop(_processes[0]);
        if (!await StartAsync(kind)) return;
        Assert.Equal(3, await ReadyAsync("full"));
        Assert.Equal("ERR queue full", await AskAsync("QPUB full t NA=="));

        // Without max= there is no limit any more.
        Assert.Equal("OK", await AskAsync("QSET full 5 30000"));
        Assert.StartsWith("OK ", await AskAsync("QPUB full t NA=="));
        Assert.Equal(4, await ReadyAsync("full"));

        // A shorter limit that drops takes the oldest away.
        Assert.Equal("OK", await AskAsync("QSET full 5 30000 max=1"));
        Assert.Equal(1, await ReadyAsync("full"));
        Assert.EndsWith(" NA==", await AskAsync("QDEQ full 1"));
        Assert.Equal("END", await _reader.ReadLineAsync());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_http_api_changes_the_options_too(string kind)
    {
        if (!await StartAsync(kind)) return;

        var created = await _http.PostAsJsonAsync("queues", new { name = "web", maxLength = 1, overflow = "reject" });
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        Assert.StartsWith("OK ", await AskAsync("QPUB web t MQ=="));
        Assert.Equal("ERR queue full", await AskAsync("QPUB web t Mg=="));

        Assert.Equal(HttpStatusCode.OK, (await _http.PutAsJsonAsync("queues/web", new { maxLength = 2, overflow = "reject" })).StatusCode);
        Assert.StartsWith("OK ", await AskAsync("QPUB web t Mg=="));
        Assert.Equal(HttpStatusCode.NotFound, (await _http.PutAsJsonAsync("queues/missing", new { })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await _http.PutAsJsonAsync("queues/web", new { overflow = "explode" })).StatusCode);
    }
}
