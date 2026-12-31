using System.Diagnostics;
using System.Security.Cryptography.X509Certificates;
using Macbeth.Delivery;
using Macbeth.Protocol.Line;

namespace Macbeth.Integration.Tests;

/// <summary>The <c>macbeth</c> command against both servers. Build it first: cargo build (in rust/).</summary>
public sealed class CliTests : IDisposable
{
    private const string Token = "cli-test-token-0123456789";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-cli-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static string Target(string name) => Path.Combine(Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust")), "target", "debug", name);

    private static async Task<(int Code, string Out, string Error)> RunAsync(string token, params string[] arguments)
    {
        var start = new ProcessStartInfo(Target("macbeth.exe")) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        foreach (var argument in arguments) start.ArgumentList.Add(argument);
        start.Environment["MACBETH_TOKEN"] = token;
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(20));
        return (process.ExitCode, (await output).Replace("\r", string.Empty).TrimEnd(), await error);
    }

    private static async Task ScenarioAsync(string server, params string[] security)
    {
        async Task<string> Ok(params string[] arguments)
        {
            var (code, output, error) = await RunAsync(Token, [.. security, "--server", server, .. arguments]);
            Assert.True(code == 0, string.Join(' ', arguments) + ": " + error);
            return output;
        }

        for (var i = 0; ; i++)
        {
            var (code, _, _) = await RunAsync(Token, [.. security, "--server", server, "ping"]);
            if (code == 0) break;
            Assert.True(i < 50, "the server does not answer");
            await Task.Delay(100);
        }

        Assert.Equal("OK 0", await Ok("publish", "sensors/a", "21 degrees"));
        Assert.Equal("0\tsensors/a\t21 degrees", await Ok("read"));
        Assert.Equal("OK created", await Ok("queue", "create", "jobs", "--deliveries", "2", "--dead-letter-topic", "dead/jobs", "--max", "10"));
        await Ok("queue", "publish", "jobs", "t/x", "first", "--priority", "3");
        var got = await Ok("queue", "get", "jobs", "5", "--wait", "1000");
        Assert.Matches(@"^\d+\tt/x\tfirst\tattempt=1\ttoken=\S+$", got);
        Assert.Equal("OK 1", await Ok("queue", "ack", "jobs", got.Split("token=")[1]));
        await Ok("queue", "publish", "jobs", "t/x", "second");
        Assert.Contains("second", await Ok("queue", "get", "jobs", "--ack"));
        Assert.Equal("STATS ready=0 delayed=0 leased=0 dead=0", await Ok("queue", "stats", "jobs"));
        await Ok("exchange", "declare", "events", "topic");
        await Ok("exchange", "bind", "events", "jobs", "orders/#");
        Assert.Equal("OK 1", await Ok("exchange", "publish", "events", "orders/new", "o-1"));
        Assert.Equal("OK 2", await Ok("topic", "create", "readings", "2"));
        Assert.StartsWith("OK ", await Ok("topic", "publish", "readings", "v", "--key", "a key"));
        Assert.Equal("OK 1", await Ok("topic", "lag", "readings", "workers"));
        Assert.Equal("PONG", await Ok("raw", "PING"));

        var refused = await RunAsync(Token, [.. security, "--server", server, "queue", "stats", "nothing"]);
        Assert.Equal(1, refused.Code);
        Assert.Contains("no such queue", refused.Error);
        var twoFields = await RunAsync(Token, [.. security, "--server", server, "publish", "a b", "x"]);
        Assert.Contains("contain spaces", twoFields.Error);
        Assert.Equal(1, (await RunAsync("not-the-token-of-the-server", [.. security, "--server", server, "ping"])).Code);
    }

    [Fact]
    public async Task A_user_logs_in_and_queue_options_are_changed()
    {
        if (!File.Exists(Target("macbeth.exe"))) return;
        using var broker = new MacbethBroker(Path.Combine(_root, "users"));
        var acl = new Macbeth.Core.Security.TopicAcl();
        acl.Add(new("alice", Macbeth.Core.Security.AclAction.Publish, "sensors/#", true));
        await using var server = new LineServer(broker, new LineServerOptions
        {
            Port = 0,
            Token = Token,
            Acl = acl,
            Users = new Dictionary<string, string> { ["alice"] = Macbeth.Core.Security.PasswordHasher.Hash("a long password of alice") },
        });
        server.Start();
        var at = $"127.0.0.1:{server.LocalPort}";
        var passwordFile = Path.Combine(_root, "password");
        File.WriteAllText(passwordFile, "a long password of alice\n");

        var sent = await RunAsync(string.Empty, "--server", at, "--user", "alice", "--password-file", passwordFile, "publish", "sensors/a", "21");
        Assert.True(sent.Code == 0, sent.Error);
        var refused = await RunAsync(string.Empty, "--server", at, "--user", "alice", "--password-file", passwordFile, "publish", "other/a", "21");
        Assert.Equal(1, refused.Code);
        Assert.Contains("not allowed", refused.Error);

        Assert.Equal("OK created", (await RunAsync(Token, "--server", at, "queue", "create", "jobs")).Out);
        var changed = await RunAsync(Token, "--server", at, "queue", "set", "jobs", "--max", "1", "--overflow", "reject");
        Assert.True(changed.Code == 0, changed.Error);
        Assert.Equal(0, (await RunAsync(Token, "--server", at, "queue", "publish", "jobs", "t/x", "one")).Code);
        var full = await RunAsync(Token, "--server", at, "queue", "publish", "jobs", "t/x", "two");
        Assert.Contains("queue full", full.Error);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Users_and_secrets_are_managed_over_the_http_api(string kind)
    {
        const string key = "cli-http-key-0123456789";
        if (!File.Exists(Target("macbeth.exe")) || (kind == "rust" && !File.Exists(Target("macbeth-server.exe")))) return;
        var web = FreePort();
        var keyFile = Path.Combine(_root, "api-key");
        File.WriteAllText(keyFile, key);
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls http://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = key;
            start.Environment["Macbeth__DataDirectory"] = Path.Combine(_root, "http-net");
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
        }
        else
        {
            start = new ProcessStartInfo(Target("macbeth-server.exe"), $"--data \"{Path.Combine(_root, "http-rust")}\" --port {FreePort()} --mqtt-port 0 --http-port {web} --api-key-file \"{keyFile}\"");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        using var server = Process.Start(start)!;
        try
        {
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{web}") };
            var started = Stopwatch.StartNew();
            while (true)
            {
                try { (await http.GetAsync("/api/v1/health")).EnsureSuccessStatusCode(); break; }
                catch (HttpRequestException) when (started.Elapsed < TimeSpan.FromSeconds(20)) { await Task.Delay(100); }
            }

            var passwordFile = Path.Combine(_root, "new-password");
            File.WriteAllText(passwordFile, "a long password for bob\n");
            async Task<string> Ok(params string[] arguments)
            {
                var (code, output, error) = await RunAsync(string.Empty, ["--http", $"http://127.0.0.1:{web}", "--api-key-file", keyFile, .. arguments]);
                Assert.True(code == 0, string.Join(' ', arguments) + ": " + error);
                return output;
            }

            await Ok("user", "set", "bob", "--password-file", passwordFile, "--role", "Reader");
            Assert.Contains("bob\tReader\tmust change password", await Ok("user", "list"));
            await Ok("secret", "set", "registry", "a \"quoted\" value");
            Assert.Contains("registry", await Ok("secret", "list"));
            await Ok("secret", "remove", "registry");
            Assert.DoesNotContain("registry", await Ok("secret", "list"));
            await Ok("user", "remove", "bob");
            Assert.DoesNotContain("bob", await Ok("user", "list"));
            var refused = await RunAsync(string.Empty, "--http", $"http://127.0.0.1:{web}", "--api-key-file", keyFile, "user", "remove", "admin");
            Assert.Equal(1, refused.Code);
            Assert.Contains("cannot be removed", refused.Error);
        }
        finally
        {
            if (!server.HasExited) server.Kill(entireProcessTree: true);
            server.WaitForExit();
        }
    }

    private static int FreePort()
    {
        using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        return ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
    }

    [Fact]
    public async Task Against_the_dotnet_server()
    {
        if (!File.Exists(Target("macbeth.exe"))) return;
        using var broker = new MacbethBroker(Path.Combine(_root, "net"));
        using var pem = X509Certificate2.CreateFromPemFile(RustMqttInteropTests.FixturePath("server.pem"), RustMqttInteropTests.FixturePath("server-key.pem"));
        using var certificate = X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
        await using var server = new LineServer(broker, new LineServerOptions { Port = 0, Token = Token, Certificate = certificate });
        server.Start();
        await ScenarioAsync("127.0.0.1:" + server.LocalPort, "--tls-ca", RustMqttInteropTests.FixturePath("ca.pem"), "--server-name", "localhost");
    }

    [Fact]
    public async Task Against_the_rust_server()
    {
        if (!File.Exists(Target("macbeth.exe")) || !File.Exists(Target("macbeth-server.exe"))) return;
        const int port = 19291;
        var token = Path.Combine(_root, "token");
        File.WriteAllText(token, Token);
        using var process = Process.Start(new ProcessStartInfo(Target("macbeth-server.exe"),
            $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port 0 --token-file \"{token}\" --tls-cert \"{RustMqttInteropTests.FixturePath("server.pem")}\" --tls-key \"{RustMqttInteropTests.FixturePath("server-key.pem")}\"")
        { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            await ScenarioAsync("127.0.0.1:" + port, "--tls-ca", RustMqttInteropTests.FixturePath("ca.pem"), "--server-name", "localhost");
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
        }
    }
}
