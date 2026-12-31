using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;

namespace Macbeth.Integration.Tests;

/// <summary>HTTPS with a certificate the server makes itself, on both servers. Build first: cargo build (in rust/).</summary>
public sealed class HttpsTests : IDisposable
{
    private const string Key = "https-test-api-key";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-https-").FullName;
    private Process? _server;

    private static string Built(string name) => Path.GetFullPath(Path.Combine(AppContext.BaseDirectory,
        "..", "..", "..", "..", "..", "rust", "target", "debug", OperatingSystem.IsWindows() ? name + ".exe" : name));

    public void Dispose()
    {
        Stop();
        try { Directory.Delete(_root, recursive: true); } catch { /* files still closing */ }
    }

    private void Stop()
    {
        if (_server is { HasExited: false }) _server.Kill(entireProcessTree: true);
        _server?.WaitForExit();
        _server = null;
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private ProcessStartInfo Server(string kind, int web, string scheme)
    {
        ProcessStartInfo start;
        if (kind == "net")
        {
            start = new ProcessStartInfo("dotnet", $"\"{Path.Combine(AppContext.BaseDirectory, "Macbeth.Server.dll")}\" --urls {scheme}://127.0.0.1:{web}");
            start.Environment["Macbeth__Orchestra__AdminKey"] = Key;
            start.Environment["Macbeth__DataDirectory"] = Path.Combine(_root, "data");
            start.Environment["Macbeth__MqttPort"] = FreePort().ToString();
            start.Environment["Macbeth__Https__Auto"] = "true";
            start.Environment["Macbeth__Https__Names"] = "broker.test";
        }
        else
        {
            File.WriteAllText(Path.Combine(_root, "key"), Key);
            start = new ProcessStartInfo(Built("macbeth-server"), $"--data \"{Path.Combine(_root, "data")}\" --port {FreePort()} --mqtt-port 0 --http-port {web} --api-key-file \"{Path.Combine(_root, "key")}\" --http-tls-auto --http-tls-name broker.test");
        }

        start.UseShellExecute = false;
        start.CreateNoWindow = true;
        return start;
    }

    private string CertificateFile(string kind) =>
        kind == "net" ? Path.Combine(_root, "data", "tls", "http.pem") : Path.Combine(_root, "data.tls", "http.pem");

    // A client that trusts that certificate and nothing else.
    private static HttpClient Trusting(string certificate, int web)
    {
        var handler = new SocketsHttpHandler();
        handler.SslOptions.RemoteCertificateValidationCallback = (_, presented, _, errors) =>
        {
            if (presented is null || (errors & SslPolicyErrors.RemoteCertificateNameMismatch) != 0) return false;
            using var chain = new X509Chain();
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            chain.ChainPolicy.CustomTrustStore.Add(X509CertificateLoader.LoadCertificateFromFile(certificate));
            return chain.Build(X509CertificateLoader.LoadCertificate(presented.GetRawCertData()));
        };
        var http = new HttpClient(handler) { BaseAddress = new Uri($"https://127.0.0.1:{web}/api/v1/") };
        http.DefaultRequestHeaders.Add("X-Api-Key", Key);
        return http;
    }

    private async Task<string> StartAsync(string kind, int web)
    {
        _server = Process.Start(Server(kind, web, "https"))!;
        var started = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                using var http = Trusting(CertificateFile(kind), web);
                (await http.GetAsync("users")).EnsureSuccessStatusCode();
                return File.ReadAllText(CertificateFile(kind));
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException && started.Elapsed < TimeSpan.FromSeconds(30))
            {
                Assert.False(_server.HasExited, "the server stopped");
                await Task.Delay(200);
            }
        }
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_server_makes_its_certificate_once_and_serves_https_with_it(string kind)
    {
        if (kind == "rust" && !File.Exists(Built("macbeth-server"))) return;
        var web = FreePort();
        var certificate = await StartAsync(kind, web);

        using (var loaded = X509CertificateLoader.LoadCertificateFromFile(CertificateFile(kind)))
        {
            var names = loaded.Extensions.OfType<X509SubjectAlternativeNameExtension>().Single();
            Assert.Contains("localhost", names.EnumerateDnsNames());
            Assert.Contains("broker.test", names.EnumerateDnsNames());
            Assert.Contains(IPAddress.Loopback, names.EnumerateIPAddresses());
            Assert.InRange(loaded.NotAfter, DateTime.Now.AddYears(1), DateTime.Now.AddDays(826));
        }

        using (var plain = new HttpClient())
        {
            await Assert.ThrowsAnyAsync<HttpRequestException>(() => plain.GetAsync($"http://127.0.0.1:{web}/api/v1/health"));
        }

        // The command line, which checks certificates its own way (rustls), accepts it too.
        if (File.Exists(Built("macbeth")))
        {
            var key = Path.Combine(_root, "cli-key");
            File.WriteAllText(key, Key);
            var cli = new ProcessStartInfo(Built("macbeth"), $"user list --http https://127.0.0.1:{web} --api-key-file \"{key}\" --tls-ca \"{CertificateFile(kind)}\"")
            { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
            using var run = Process.Start(cli)!;
            var said = run.StandardOutput.ReadToEndAsync();
            var complained = await run.StandardError.ReadToEndAsync();
            await run.WaitForExitAsync();
            Assert.True(run.ExitCode == 0, complained + await said);
        }

        // The same certificate after a restart: clients that trust it go on doing so.
        Stop();
        Assert.Equal(certificate, await StartAsync(kind, web));
    }

    [Fact]
    public async Task The_net_server_refuses_to_start_when_https_is_asked_but_it_listens_in_the_clear()
    {
        var start = Server("net", FreePort(), "http");
        start.RedirectStandardError = true;
        start.RedirectStandardOutput = true;
        _server = Process.Start(start)!;
        var output = _server.StandardOutput.ReadToEndAsync();
        var error = _server.StandardError.ReadToEndAsync();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await _server.WaitForExitAsync(limit.Token);
        Assert.NotEqual(0, _server.ExitCode);
        Assert.Contains("https://", await error + await output);
    }
}
