using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text;
using Macbeth.Core.Security;

namespace Macbeth.Integration.Tests;

/// <summary>Users of the line protocol, held to the ACL, on both servers. Build first: cargo build (in rust/).</summary>
public sealed class LinePermissionTests : IDisposable
{
    private static readonly string RustServer = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "..", "..", "..", "..", "..", "rust", "target", "debug", OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private const string Key = "line-permission-test-key";
    private const string Token = "line-permission-test-token";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-line-acl-").FullName;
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
    public async Task A_user_of_the_line_protocol_does_only_what_the_rules_allow(string kind)
    {
        var port = FreePort();
        var web = FreePort();
        var hash = PasswordHasher.Hash("alice has a long password");
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.Environment["Macbeth__DataDirectory"] = _root;
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Line__Port"] = port.ToString();
            start.Environment["Macbeth__Line__Token"] = Token;
            start.Environment["Macbeth__Line__Users__alice"] = hash;
        }
        else
        {
            if (!File.Exists(RustServer)) return;
            File.WriteAllText(Path.Combine(_root, "key"), Key);
            File.WriteAllText(Path.Combine(_root, "token"), Token);
            File.WriteAllText(Path.Combine(_root, "users"), "alice:" + hash + "\n");
            start = new ProcessStartInfo(RustServer, $"--data \"{Path.Combine(_root, "data")}\" --port {port} --mqtt-port 0 --http-port {web} " +
                $"--api-key-file \"{Path.Combine(_root, "key")}\" --token-file \"{Path.Combine(_root, "token")}\" --line-users \"{Path.Combine(_root, "users")}\"");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        _server = Process.Start(start)!;

        var admin = await ConnectAsync(port);
        Assert.Equal("OK", await admin.SendAsync($"AUTH {Token}"));
        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{web}/api/v1/") };
        http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        var started = Stopwatch.StartNew();
        while (true)
        {
            try { (await http.GetAsync("health")).EnsureSuccessStatusCode(); break; }
            catch (HttpRequestException) when (started.Elapsed < TimeSpan.FromSeconds(20)) { await Task.Delay(100); }
        }

        foreach (var (action, filter, allow) in new[]
        {
            ("Publish", "sensors/#", true), ("Subscribe", "sensors/#", true),
            ("Publish", "$queue/jobs", true), ("Subscribe", "$queue/jobs", true),
        })
        {
            (await http.PostAsJsonAsync("acl", new { user = "alice", action, topicFilter = filter, allow })).EnsureSuccessStatusCode();
        }

        Assert.StartsWith("OK", await admin.SendAsync("QCREATE jobs 3 30000"));
        Assert.StartsWith("OK", await admin.SendAsync("QCREATE payroll 3 30000"));
        Assert.StartsWith("OK", await admin.SendAsync($"PUB secret/plan {B64("s")}"));

        var wrong = await ConnectAsync(port);
        Assert.StartsWith("ERR", await wrong.SendAsync("LOGIN alice not the password"));
        var nobody = await ConnectAsync(port);
        Assert.StartsWith("ERR", await nobody.SendAsync($"PUB sensors/t {B64("x")}"));

        var alice = await ConnectAsync(port);
        Assert.Equal("OK", await alice.SendAsync("LOGIN alice alice has a long password"));
        Assert.StartsWith("OK", await alice.SendAsync($"PUB sensors/t {B64("21")}"));
        Assert.Equal("ERR not allowed", await alice.SendAsync($"PUB secret/plan {B64("x")}"));
        Assert.StartsWith("OK", await alice.SendAsync($"QPUB jobs work/item {B64("work")}"));
        Assert.Equal("ERR not allowed", await alice.SendAsync($"QPUB payroll pay/item {B64("x")}"));
        Assert.Contains(await alice.ListAsync("QDEQ jobs 1"), l => l.StartsWith("L ", StringComparison.Ordinal));
        Assert.Equal(["ERR not allowed"], await alice.ListAsync("QDEQ payroll 1"));

        // Reading the log shows only what the user may read.
        var seen = await alice.ListAsync("READ 0 100");
        Assert.Contains(seen, l => l.Contains(" sensors/t ", StringComparison.Ordinal));
        Assert.DoesNotContain(seen, l => l.Contains("secret/", StringComparison.Ordinal));

        // What manages the server is for the token; a refused BULK sends no payload lines and leaves the connection in step.
        foreach (var command in new[] { "QCREATE mine 1 1000", "QSET jobs 1 1000", "COMPACT", "RETAIN BYTES 1", "CLUSTER", "GREAD g 1", "XDECLARE x direct" })
            Assert.Equal("ERR not allowed", await alice.SendAsync(command));
        Assert.Equal("ERR not allowed", await alice.SendAsync("BULK secret/x 2"));
        Assert.Equal("PONG", await alice.SendAsync("PING"));

        // The SDK logs in the same way.
        await using var sdk = await Macbeth.Sdk.MacbethRustClient.ConnectAsync("127.0.0.1", port,
            new Macbeth.Sdk.RustConnectionOptions { User = "alice", Password = "alice has a long password" });
        await Assert.ThrowsAsync<InvalidOperationException>(() => sdk.TryLockAsync("acme", "job", "me", TimeSpan.FromSeconds(5))); // no rule for the lock

        // The token still does everything.
        Assert.StartsWith("OK", await admin.SendAsync($"QPUB payroll pay/item {B64("x")}"));
    }
}
