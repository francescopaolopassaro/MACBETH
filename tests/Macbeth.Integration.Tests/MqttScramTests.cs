using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Integration.Tests;

/// <summary>
/// MQTT 5 enhanced authentication with SCRAM-SHA-256 on both servers. The client side here is written from RFC 5802,
/// apart from the servers. The Rust cases return without running when macbeth-server has not been built.
/// </summary>
public sealed class MqttScramTests : IAsyncLifetime
{
    private const string Password = "s3cret";
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "macbeth-scram", Guid.NewGuid().ToString("N"));
    private readonly List<TcpClient> _clients = [];
    private MacbethBroker? _broker;
    private MqttServer? _server;
    private Process? _process;
    private int _port;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        foreach (var client in _clients) client.Dispose();
        if (_server is not null) await _server.DisposeAsync();
        _broker?.Dispose();
        if (_process is not null)
        {
            if (!_process.HasExited) _process.Kill(entireProcessTree: true);
            await _process.WaitForExitAsync();
        }

        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private static string RustServer => Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..",
        "rust", "target", "debug", OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server"));

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>alice has a SCRAM verifier, bob the usual PBKDF2 hash.</summary>
    private async Task<bool> StartAsync(string kind, string? alice = null)
    {
        alice ??= PasswordHasher.HashScram(Password, 10_000);
        var bob = PasswordHasher.Hash(Password, 10_000);
        if (kind == "net")
        {
            _broker = new MacbethBroker(Path.Combine(_dir, "data"));
            _server = new MqttServer(_broker, new MqttServerOptions
            {
                Port = 0,
                IpAddress = "127.0.0.1",
                Users = new Dictionary<string, string> { ["alice"] = alice, ["bob"] = bob },
            });
            await _server.StartAsync();
            _port = _server.LocalPort;
            return true;
        }

        if (!File.Exists(RustServer)) return false;
        File.WriteAllText(Path.Combine(_dir, "users.txt"), $"alice:{alice}\nbob:{bob}\n");
        _port = FreePort();
        _process = Process.Start(new ProcessStartInfo(RustServer,
            $"--data \"{Path.Combine(_dir, "data")}\" --port {FreePort()} --mqtt-port {_port} --mqtt-users \"{Path.Combine(_dir, "users.txt")}\"")
        { UseShellExecute = false, CreateNoWindow = true })!;
        for (var i = 0; i < 100; i++)
        {
            try
            {
                using var probe = new TcpClient();
                await probe.ConnectAsync("127.0.0.1", _port);
                return true;
            }
            catch (SocketException) { await Task.Delay(100); }
        }

        throw new InvalidOperationException("the Rust server did not start");
    }

    private static byte[] Lp(string text) => Lp(Encoding.UTF8.GetBytes(text));

    private static byte[] Lp(byte[] bytes) => [(byte)(bytes.Length >> 8), (byte)bytes.Length, .. bytes];

    private static byte[] Properties(string method, string? data)
    {
        byte[] list = [0x15, .. Lp(method), .. data is null ? [] : (byte[])[0x16, .. Lp(data)]];
        Assert.True(list.Length < 128);
        return [(byte)list.Length, .. list];
    }

    private async Task<NetworkStream> OpenAsync()
    {
        var client = new TcpClient();
        _clients.Add(client);
        await client.ConnectAsync("127.0.0.1", _port);
        return client.GetStream();
    }

    private static async Task SendAsync(Stream stream, byte type, byte[] body) => await stream.WriteAsync(MqttCodec.Frame(type, 0, body));

    private static async Task<RawPacket> ReadAsync(Stream stream)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        return await MqttCodec.ReadPacketAsync(stream, 100_000, limit.Token);
    }

    /// <summary>The authentication data (property 0x16) of a property list that starts with its length.</summary>
    private static string Data(ReadOnlySpan<byte> properties)
    {
        var at = 0;
        while ((properties[at++] & 0x80) != 0) { }
        while (at < properties.Length)
        {
            var id = properties[at++];
            if (id is 0x15 or 0x16 or 0x1A or 0x12 or 0x1F)
            {
                var length = (properties[at] << 8) | properties[at + 1];
                if (id == 0x16) return Encoding.UTF8.GetString(properties.Slice(at + 2, length));
                at += 2 + length;
            }
            else
            {
                at += id is 0x21 or 0x22 ? 2 : id is 0x11 or 0x27 ? 4 : 1;
            }
        }

        throw new InvalidOperationException("no authentication data");
    }

    /// <summary>The client's final message and the server signature it must be answered with.</summary>
    private static (string Final, string Expected) Prove(string password, string bare, string serverFirst)
    {
        var fields = serverFirst.Split(',').ToDictionary(f => f[0], f => f[2..]);
        var salted = Rfc2898DeriveBytes.Pbkdf2(password, Convert.FromBase64String(fields['s']), int.Parse(fields['i']), HashAlgorithmName.SHA256, 32);
        var clientKey = HMACSHA256.HashData(salted, "Client Key"u8);
        var withoutProof = "c=biws,r=" + fields['r'];
        var message = Encoding.UTF8.GetBytes($"{bare},{serverFirst},{withoutProof}");
        var signature = HMACSHA256.HashData(SHA256.HashData(clientKey), message);
        var proof = clientKey.Zip(signature, (a, b) => (byte)(a ^ b)).ToArray();
        var verifier = HMACSHA256.HashData(HMACSHA256.HashData(salted, "Server Key"u8), message);
        return ($"{withoutProof},p={Convert.ToBase64String(proof)}", "v=" + Convert.ToBase64String(verifier));
    }

    /// <summary>CONNECT with SCRAM. Returns the CONNACK and the signature it must carry.</summary>
    private async Task<(Stream Stream, RawPacket ConnAck, string Expected)> LoginAsync(string user, string password)
    {
        var stream = await OpenAsync();
        var bare = $"n={user},r=clientnonce123";
        await SendAsync(stream, MqttCodec.Connect,
            [.. Lp("MQTT"), 5, 0x02, 0, 30, .. Properties("SCRAM-SHA-256", "n,," + bare), .. Lp("scram-" + user)]);
        var challenge = await ReadAsync(stream);
        Assert.Equal(15, challenge.Type);
        Assert.Equal(0x18, challenge.Body[0]);
        var serverFirst = Data(challenge.Body.AsSpan(1));
        Assert.StartsWith("r=clientnonce123", serverFirst);
        var (final, expected) = Prove(password, bare, serverFirst);
        await SendAsync(stream, 15, [0x18, .. Properties("SCRAM-SHA-256", final)]);
        return (stream, await ReadAsync(stream), expected);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Scram_proves_both_sides_and_can_be_repeated(string kind)
    {
        if (!await StartAsync(kind)) return;
        var (stream, connAck, expected) = await LoginAsync("alice", Password);
        Assert.Equal(MqttCodec.ConnAck, connAck.Type);
        Assert.Equal(0, connAck.Body[1]);
        Assert.Equal(expected, Data(connAck.Body.AsSpan(2)));

        // Authenticating again on the open connection.
        var bare = "n=alice,r=second456";
        await SendAsync(stream, 15, [0x19, .. Properties("SCRAM-SHA-256", "n,," + bare)]);
        var challenge = await ReadAsync(stream);
        Assert.Equal(15, challenge.Type);
        var (final, again) = Prove(Password, bare, Data(challenge.Body.AsSpan(1)));
        await SendAsync(stream, 15, [0x18, .. Properties("SCRAM-SHA-256", final)]);
        var done = await ReadAsync(stream);
        Assert.Equal(0x00, done.Body[0]);
        Assert.Equal(again, Data(done.Body.AsSpan(1)));
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_wrong_password_an_unknown_user_and_a_hash_without_scram_are_refused(string kind)
    {
        if (!await StartAsync(kind)) return;
        foreach (var (user, password) in new[] { ("alice", "wrong"), ("nobody", Password), ("bob", Password) })
        {
            var (_, connAck, _) = await LoginAsync(user, password);
            Assert.Equal(MqttCodec.ConnAck, connAck.Type);
            Assert.True(connAck.Body[1] == 0x86, $"{user}: 0x{connAck.Body[1]:X2}");
        }
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task A_scram_user_can_still_log_in_with_the_password(string kind)
    {
        if (!await StartAsync(kind)) return;
        foreach (var (password, code) in new[] { (Password, 0x00), ("wrong", 0x86) })
        {
            var stream = await OpenAsync();
            await SendAsync(stream, MqttCodec.Connect, [.. Lp("MQTT"), 5, 0xC2, 0, 30, 0, .. Lp("plain"), .. Lp("alice"), .. Lp(password)]);
            Assert.Equal(code, (await ReadAsync(stream)).Body[1]);
        }
    }

    /// <summary>The Rust server writes the same hashes the .NET one reads, from a password on standard input.</summary>
    [Fact]
    public async Task The_rust_server_hashes_passwords_both_servers_accept()
    {
        if (!File.Exists(RustServer)) return;
        foreach (var scram in new[] { false, true })
        {
            using var process = Process.Start(new ProcessStartInfo(RustServer, "--hash-password" + (scram ? " --scram" : ""))
            { UseShellExecute = false, CreateNoWindow = true, RedirectStandardInput = true, RedirectStandardOutput = true })!;
            await process.StandardInput.WriteLineAsync(Password);
            process.StandardInput.Close();
            var hash = (await process.StandardOutput.ReadToEndAsync().WaitAsync(TimeSpan.FromSeconds(30))).Trim();
            await process.WaitForExitAsync();
            Assert.StartsWith(scram ? "scram-sha-256$" : "pbkdf2-sha256$", hash);
            Assert.True(PasswordHasher.Verify(Password, hash));
            Assert.False(PasswordHasher.Verify("wrong", hash));
        }
    }
}
