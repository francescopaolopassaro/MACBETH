using System.Diagnostics;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Delivery;
using Macbeth.Protocol.Line;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

/// <summary>The same lines, sent to the .NET server and to the Rust server, must get the same replies.</summary>
public sealed class LineProtocolTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-line-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static string B64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private sealed class Raw : IDisposable
    {
        private readonly TcpClient _tcp;
        private readonly StreamReader _reader;
        private readonly StreamWriter _writer;

        private Raw(TcpClient tcp)
        {
            _tcp = tcp;
            _tcp.ReceiveTimeout = 10_000;
            _reader = new StreamReader(tcp.GetStream(), new UTF8Encoding(false));
            _writer = new StreamWriter(tcp.GetStream(), new UTF8Encoding(false)) { NewLine = "\n", AutoFlush = true };
        }

        public static async Task<Raw> ConnectAsync(int port)
        {
            for (var i = 0; ; i++)
            {
                var tcp = new TcpClient();
                try
                {
                    await tcp.ConnectAsync("127.0.0.1", port);
                    return new Raw(tcp);
                }
                catch (SocketException) when (i < 50)
                {
                    tcp.Dispose();
                    await Task.Delay(100);
                }
            }
        }

        public void Send(string line) => _writer.WriteLine(line);

        public string Read() => _reader.ReadLine() ?? "<closed>";

        /// <summary>The whole reply: one line, or the lines up to END.</summary>
        public List<string> Ask(string line)
        {
            Send(line);
            var replies = new List<string> { Read() };
            var command = line.Split(' ')[0];
            var list = command is "READ" or "QDEQ" or "GREAD" or "GROUPS" or "PPOLL" || line == "PRESENCE LIST";
            while (list && replies[^1] != "END" && !replies[^1].StartsWith("ERR", StringComparison.Ordinal)) replies.Add(Read());
            return replies;
        }

        public void Dispose() => _tcp.Dispose();
    }

    /// <summary>
    /// Lease tokens and timestamps differ from one server to the other, and so do the offsets of queued messages: the
    /// .NET queues share the main log, the Rust ones number their own messages.
    /// </summary>
    private static string Comparable(string reply)
    {
        var w = reply.Split(' ');
        if (w[0] == "L" && w.Length == 6) (w[1], w[2]) = ("token", "offset");
        else if (w[0] == "R" && w.Length == 6) w[3] = "time";
        else if (w.Length == 4 && long.TryParse(w[0], out _) && long.TryParse(w[1], out _)) (w[0], w[1]) = ("offset", "time");
        return string.Join(' ', w);
    }

    private static List<string> Run(Raw client)
    {
        var said = new List<string>();
        var token = string.Empty;
        void Ask(string line)
        {
            var replies = client.Ask(line.Replace("{token}", token, StringComparison.Ordinal));
            foreach (var received in replies)
            {
                var reply = received;
                if (reply.StartsWith("OK ", StringComparison.Ordinal))
                {
                    if (line.StartsWith("QPUB ", StringComparison.Ordinal)) reply = "OK offset";
                    else if (line.StartsWith("TCOMMIT", StringComparison.Ordinal)) reply = "OK offsets " + reply.Split(' ')[2];
                }

                if (reply.StartsWith("L ", StringComparison.Ordinal)) token = reply.Split(' ')[1];
                said.Add(line + " -> " + Comparable(reply));
            }
        }

        Ask("PING");
        Ask("PUB a/b " + B64("one"));
        Ask("PUB a/c " + B64("two"));
        Ask("READ 0 10");
        Ask("GREAD readers 1");
        Ask("GCOMMIT readers 1");
        Ask("GREAD readers 5");
        Ask("GLAG readers");
        Ask("GROUPS");
        Ask("GCOMMIT readers 99");

        Ask("QCREATE jobs 2 30000 dead/jobs");
        Ask("QCREATE jobs 2 30000");
        Ask("QPUB jobs t/x " + B64("low"));
        Ask("QPUB jobs t/x " + B64("high") + " 7");
        Ask("QPUB jobs t/x " + B64("bad") + " 12");
        Ask("QPUB nothing t/x " + B64("lost"));
        Ask("QSTATS jobs");
        Ask("QDEQ jobs 1");
        Ask("QNACK jobs {token}");
        Ask("QDEQ jobs 1");
        Ask("QNACK jobs {token}");
        Ask("QSTATS jobs");
        Ask("QREPLAY jobs");
        Ask("QDEQ jobs 5");
        Ask("QACK jobs {token}");
        Ask("QACK jobs {token}");
        Ask("QDEQ nothing 1");

        // A message given back without delay is the next one, ahead of those that came after it.
        Ask("QCREATE order 9 30000");
        Ask("QPUB order t/x " + B64("first"));
        Ask("QPUB order t/x " + B64("second"));
        Ask("QDEQ order 1");
        Ask("QNACK order {token}");
        Ask("QDEQ order 2");

        Ask("XDECLARE events topic");
        Ask("XDECLARE events fanout");
        Ask("QCREATE audit 5 30000");
        Ask("XBIND events audit orders/#");
        Ask("XBIND events nobody orders/#");
        Ask("XPUB events orders/new " + B64("o-1"));
        Ask("XPUB events other " + B64("o-2"));
        Ask("XPUB nowhere x " + B64("o-3"));
        Ask("QDEQ audit 5 100");
        Ask("XUNBIND events audit orders/#");
        Ask("XUNBIND events audit orders/#");

        Ask("XDECLARE Logs.By-Words words");
        Ask("XBIND Logs.By-Words audit app.*.error");
        Ask("XBIND Logs.By-Words order #.fatal");
        Ask("XPUB Logs.By-Words app.api.error " + B64("e1"));
        Ask("XPUB Logs.By-Words app.api.web.error " + B64("e2"));
        Ask("XPUB Logs.By-Words a.b.c.fatal " + B64("e3"));
        Ask("XPUB Logs.By-Words fatal " + B64("e4"));
        Ask("XPUB Logs.By-Words app..error " + B64("e5"));

        // Priorities of exchange publishes, and what queues hold does not show in the main log.
        Ask("QCREATE ranked 5 30000");
        Ask("XDECLARE by-rank fanout");
        Ask("XBIND by-rank ranked all");
        Ask("XPUB by-rank a/b " + B64("low"));
        Ask("XPUB by-rank a/b " + B64("high") + " 8");
        Ask("XPUB by-rank a/b " + B64("middle") + " 4");
        Ask("XPUB by-rank a/b " + B64("bad") + " 12");
        Ask("QDEQ ranked 5");
        Ask("READ 0 100");

        Ask("PCREATE readings 2");
        Ask("PPUB readings " + B64("k1") + " " + B64("v1"));
        Ask("PPUB readings " + B64("k1") + " " + B64("v2") + " producer 1");
        Ask("PPUB readings " + B64("k1") + " " + B64("v2") + " producer 1");
        Ask("PJOIN readings workers w1");
        Ask("PBEAT readings workers w1");
        Ask("PPOLL readings workers w1 1 10");
        Ask("PLAG readings workers");
        Ask("PCOMMIT readings workers w1 99 0 1");
        Ask("PLEAVE readings workers w1");

        Ask("TBEGIN");
        Ask("TPUB a/d " + B64("three"));
        Ask("TPPUB readings - " + B64("v3"));
        Ask("TCOMMIT tx 1");
        Ask("TBEGIN");
        Ask("TPUB a/d " + B64("three"));
        Ask("TCOMMIT tx 1");
        Ask("TCOMMIT");

        Ask("DEDUP order-1 60000");
        Ask("DEDUP order-1 60000");
        Ask("PRESENCE SET d1 60000 " + B64("on"));
        Ask("PRESENCE GET d1");
        Ask("PRESENCE LIST");
        Ask("PRESENCE CLEAR d1");
        Ask("PRESENCE GET d1");
        Ask("RATE 1000 10");
        Ask("RATE OFF");

        Ask("RETAIN BYTES 100000000");
        Ask("RETAIN AGE 999999999");
        Ask("RETAIN SIZE 1");
        Ask("RETAIN");
        client.Send("COMPACT");
        said.Add(client.Read().Split(' ')[0]); // the sizes of the two logs differ

        client.Send("BULK a/bulk 2");
        said.Add(client.Read());
        client.Send(B64("b1"));
        client.Send(B64("b2"));
        said.Add(string.Join(' ', client.Read().Split(' ').Take(3))); // stored and rejected; the offsets differ
        Ask("PING");
        return said;
    }

    [Fact]
    public async Task With_tls_the_dotnet_line_port_asks_for_the_client_certificate_and_the_token()
    {
        static X509Certificate2 Load(string name, string key)
        {
            using var pem = X509Certificate2.CreateFromPemFile(RustMqttInteropTests.FixturePath(name), RustMqttInteropTests.FixturePath(key));
            return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
        }

        using var serverCertificate = Load("server.pem", "server-key.pem");
        using var clientCertificate = Load("client.pem", "client-key.pem");
        using var authority = X509CertificateLoader.LoadCertificateFromFile(RustMqttInteropTests.FixturePath("ca.pem"));
        using var broker = new MacbethBroker(Path.Combine(_root, "tls"));
        const string token = "line-tls-token-0123456789";
        await using var server = new LineServer(broker, new LineServerOptions { Port = 0, Certificate = serverCertificate, ClientAuthority = authority, Token = token, HandshakeTimeout = TimeSpan.FromMinutes(2) });
        server.Start();

        async Task<string?> AskAsync(X509Certificate2? mine, params string[] lines)
        {
            using var tcp = new TcpClient();
            await tcp.ConnectAsync("127.0.0.1", server.LocalPort);
            await using var secure = new SslStream(tcp.GetStream(), false, RustMqttInteropTests.ValidateAgainstTestCa);
            try
            {
                await secure.AuthenticateAsClientAsync(new SslClientAuthenticationOptions { TargetHost = "localhost", ClientCertificates = mine is null ? null : [mine] });
                using var reader = new StreamReader(secure, leaveOpen: true);
                string? reply = null;
                foreach (var line in lines)
                {
                    await secure.WriteAsync(Encoding.UTF8.GetBytes(line + "\n"));
                    reply = await reader.ReadLineAsync();
                }

                return reply;
            }
            catch (Exception ex) when (ex is IOException or AuthenticationException)
            {
                return null; // refused
            }
        }

        Assert.Equal("PONG", await AskAsync(clientCertificate, "AUTH " + token, "PING"));
        Assert.NotEqual("PONG", await AskAsync(clientCertificate, "PING"));
        Assert.Null(await AskAsync(null, "AUTH " + token, "PING"));
    }

    [Fact]
    public async Task The_two_servers_answer_the_same_lines_the_same_way()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "net"));
        await using var server = new LineServer(broker, new LineServerOptions { Port = 0 });
        server.Start();
        List<string> dotnet;
        using (var client = await Raw.ConnectAsync(server.LocalPort)) dotnet = Run(client);

        // What the lines must give, whichever server reads them.
        Assert.Contains("PING -> PONG", dotnet);
        Assert.Contains("GLAG readers -> LAG 1", dotnet);
        Assert.Contains("QSTATS jobs -> STATS ready=1 delayed=0 leased=0 dead=1", dotnet);
        Assert.Contains("OK 2 0", dotnet);

        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe)) return; // build the Rust server first: cargo build -p macbeth-server

        const int port = 19290;
        using var rust = Process.Start(new ProcessStartInfo(exe, $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            using var client = await Raw.ConnectAsync(port);
            var expected = Run(client);
            var differences = expected.Zip(dotnet).Where(p => p.First != p.Second).Select(p => $"rust: {p.First} | .net: {p.Second}").ToList();
            Assert.True(differences.Count == 0 && expected.Count == dotnet.Count, $"{expected.Count} vs {dotnet.Count}\n" + string.Join("\n", differences));
        }
        finally
        {
            if (!rust.HasExited) rust.Kill(entireProcessTree: true);
            rust.WaitForExit();
        }
    }

    [Fact]
    public async Task The_dotnet_client_of_the_rust_server_works_with_a_token_on_the_dotnet_server()
    {
        const string token = "line-protocol-test-token";
        using var broker = new MacbethBroker(Path.Combine(_root, "sdk"));
        await using var server = new LineServer(broker, new LineServerOptions { Port = 0, Token = token });
        server.Start();

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            MacbethRustClient.ConnectAsync("127.0.0.1", server.LocalPort, new RustConnectionOptions(Token: "not-the-token-at-all")));

        await using var client = await MacbethRustClient.ConnectAsync("127.0.0.1", server.LocalPort, new RustConnectionOptions(Token: token));
        await client.PingAsync();
        Assert.True(await client.CreateQueueAsync("orders"));
        await client.QueueEnqueueAsync("orders", "orders/created", "o-1"u8.ToArray());
        var lease = Assert.Single(await client.QueueDequeueAsync("orders", 1, TimeSpan.FromSeconds(1)));
        Assert.True(await client.QueueAckAsync("orders", lease.Token));
    }

    [Fact]
    public void The_network_needs_a_token_or_client_certificates()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "open"));
        Assert.Throws<ArgumentException>(() => new LineServer(broker, new LineServerOptions { IpAddress = "0.0.0.0" }));
        Assert.Throws<ArgumentException>(() => new LineServer(broker, new LineServerOptions { Token = "short" }));
    }
}
