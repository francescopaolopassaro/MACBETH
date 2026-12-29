using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Integration.Tests;

/// <summary>
/// The .NET MQTT client talks to the Rust MQTT server (the real binary). Skipped when rust/target/debug/macbeth-server.exe
/// has not been built (cargo build -p macbeth-server).
/// </summary>
public sealed class RustMqttInteropTests
{
    private static string? RustServer()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        return File.Exists(exe) ? exe : null;
    }

    /// Checks the server certificate chain against the fixed test CA (tests/fixtures/tls/ca.pem), so the
    /// client verifies the server instead of accepting any certificate. Hostname is not compared: the test
    /// server certificate names localhost and the tests connect to 127.0.0.1.
    internal static bool ValidateAgainstTestCa(object sender, System.Security.Cryptography.X509Certificates.X509Certificate? certificate,
        System.Security.Cryptography.X509Certificates.X509Chain? chain, System.Net.Security.SslPolicyErrors errors)
    {
        if (certificate is null || chain is null)
        {
            return false;
        }
        var ca = X509CertificateLoader.LoadCertificateFromFile(FixturePath("ca.pem"));
        using var policy = new X509Chain();
        policy.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        policy.ChainPolicy.CustomTrustStore.Add(ca);
        policy.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        var built = policy.Build(new X509Certificate2(certificate));
        return built && policy.ChainElements[^1].Certificate.Thumbprint == ca.Thumbprint;
    }

    /// Fixed test PKI shared with the Rust tests: tests/fixtures/tls (valid until 2050).
    internal static string FixturePath(string name)
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent!)
        {
            var candidate = Path.Combine(dir.FullName, "tests", "fixtures", "tls", name);
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }
        throw new FileNotFoundException($"test fixture {name} not found above {AppContext.BaseDirectory}");
    }

    private static Process Start(string exe, string data, int port, int mqttPort, params string[] extra)
    {
        var args = $"--data \"{data}\" --port {port} --mqtt-port {mqttPort} " + string.Join(' ', extra);
        return Process.Start(new ProcessStartInfo(exe, args) { UseShellExecute = false, CreateNoWindow = true })!;
    }

    private static async Task<MqttClient> ConnectWithRetryAsync(int port, string clientId, string? user = null, string? password = null, bool tls = false)
    {
        for (var i = 0; ; i++)
        {
            var client = new MqttClient();
            try
            {
                await client.ConnectAsync("127.0.0.1", port, clientId, user, password, useTls: tls,
                    serverCertificateValidation: tls ? ValidateAgainstTestCa : null);
                return client;
            }
            catch (SocketException) when (i < 50)
            {
                await client.DisposeAsync();
                await Task.Delay(100);
            }
        }
    }

    private static async Task<List<ReceivedMessage>> ReceiveAsync(MqttClient client, int count)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var received = new List<ReceivedMessage>();
        while (received.Count < count)
        {
            received.Add(await client.Messages.ReadAsync(cts.Token));
        }

        return received;
    }

    private static void Cleanup(Process proc, string data)
    {
        if (!proc.HasExited) proc.Kill(entireProcessTree: true);
        proc.WaitForExit();
        if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
    }

    [Fact]
    public async Task Dotnet_client_publishes_and_subscribes_on_the_rust_mqtt_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt", Guid.NewGuid().ToString("N"));
        const int port = 18851, mqttPort = 18852;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString());
        try
        {
            await using var watcher = await ConnectWithRetryAsync(mqttPort, "watcher");
            Assert.Equal(1, await watcher.SubscribeAsync("sensors/#", qos: 1));

            await using var sensor = await ConnectWithRetryAsync(mqttPort, "sensor");
            await sensor.PublishAsync("sensors/room1", Encoding.UTF8.GetBytes("21.5"), qos: 0);
            await sensor.PublishAsync("sensors/room2", Encoding.UTF8.GetBytes("22.0"), qos: 1); // waits for PUBACK

            var messages = await ReceiveAsync(watcher, 2);
            Assert.Equal("sensors/room1", messages[0].Topic);
            Assert.Equal("21.5", Encoding.UTF8.GetString(messages[0].Payload));
            Assert.Equal("sensors/room2", messages[1].Topic);
            Assert.Equal("22.0", Encoding.UTF8.GetString(messages[1].Payload));
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    [Fact]
    public async Task Rust_mqtt_server_checks_pbkdf2_passwords_and_topic_acls_from_dotnet()
    {
        var exe = RustServer();
        if (exe is null) return;

        var dir = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-auth", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        // Hash created by the .NET PasswordHasher, the same format the Rust server verifies.
        var hash = PasswordHasher.Hash("s3cret", 10_000);
        var usersPath = Path.Combine(dir, "users.txt");
        File.WriteAllText(usersPath, $"alice:{hash}\nbob:{hash}\n");
        var aclPath = Path.Combine(dir, "acl.txt");
        File.WriteAllText(aclPath, "default allow\nrule alice publish secret/# deny\n");

        var data = Path.Combine(dir, "data");
        const int port = 18861, mqttPort = 18862;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString(), "--mqtt-users", $"\"{usersPath}\"", "--mqtt-acl", $"\"{aclPath}\"");
        try
        {
            // Wrong password is refused with CONNACK 4.
            var wrong = await Assert.ThrowsAsync<MqttProtocolException>(async () =>
            {
                var client = new MqttClient();
                try
                {
                    await client.ConnectAsync("127.0.0.1", mqttPort, "mallory", "alice", "wrong");
                }
                finally
                {
                    await client.DisposeAsync();
                }
            });
            Assert.Contains("return code 4", wrong.Message);

            await using var bob = await ConnectWithRetryAsync(mqttPort, "bob", "bob", "s3cret");
            Assert.Equal(0, await bob.SubscribeAsync("#", qos: 0)); // QoS 0 requested, QoS 0 granted

            await using var alice = await ConnectWithRetryAsync(mqttPort, "alice", "alice", "s3cret");
            await alice.PublishAsync("secret/key", Encoding.UTF8.GetBytes("hidden"), qos: 0);
            await alice.PublishAsync("public/news", Encoding.UTF8.GetBytes("open"), qos: 0);

            // The ACL drops the secret publish, so the first message bob gets is the public one.
            var first = (await ReceiveAsync(bob, 1))[0];
            Assert.Equal("public/news", first.Topic);
        }
        finally
        {
            Cleanup(proc, data);
            if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task Dotnet_client_talks_mqtt_over_tls_to_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var dir = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-tls", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var certPath = FixturePath("server.pem");
        var keyPath = FixturePath("server-key.pem");

        var data = Path.Combine(dir, "data");
        const int port = 18871, mqttPort = 18872;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString(), "--mqtt-tls-cert", $"\"{certPath}\"", "--mqtt-tls-key", $"\"{keyPath}\"");
        try
        {
            await using var reader = await ConnectWithRetryAsync(mqttPort, "tls-reader", tls: true);
            Assert.Equal(1, await reader.SubscribeAsync("tls/#", qos: 1));

            await using var writer = await ConnectWithRetryAsync(mqttPort, "tls-writer", tls: true);
            await writer.PublishAsync("tls/ping", Encoding.UTF8.GetBytes("encrypted"), qos: 1);

            var message = (await ReceiveAsync(reader, 1))[0];
            Assert.Equal("tls/ping", message.Topic);
            Assert.Equal("encrypted", Encoding.UTF8.GetString(message.Payload));
        }
        finally
        {
            Cleanup(proc, data);
            if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task Retained_message_from_dotnet_reaches_a_late_subscriber_on_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-retained", Guid.NewGuid().ToString("N"));
        const int port = 18881, mqttPort = 18882;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString());
        try
        {
            await using (var setter = await ConnectWithRetryAsync(mqttPort, "setter"))
            {
                await setter.PublishAsync("home/thermostat", Encoding.UTF8.GetBytes("20.5"), qos: 0, retain: true);
                // A QoS 1 round trip makes sure the broker has stored the retained message before the late subscriber connects.
                await setter.PublishAsync("home/sync", Encoding.UTF8.GetBytes("ok"), qos: 1);
            }

            await using var late = await ConnectWithRetryAsync(mqttPort, "late");
            Assert.Equal(0, await late.SubscribeAsync("home/#", qos: 0));
            var message = (await ReceiveAsync(late, 1))[0];
            Assert.Equal("home/thermostat", message.Topic);
            Assert.Equal("20.5", Encoding.UTF8.GetString(message.Payload));
            Assert.True(message.Retain, "retained delivery keeps the retain flag");
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    [Fact]
    public async Task Last_will_from_dotnet_is_published_on_drop_and_discarded_on_clean_disconnect()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-will", Guid.NewGuid().ToString("N"));
        const int port = 18891, mqttPort = 18892;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString());
        try
        {
            await using var watcher = await ConnectWithRetryAsync(mqttPort, "watcher");
            Assert.Equal(0, await watcher.SubscribeAsync("devices/#", qos: 0));

            // Device that drops: DisposeAsync closes the socket without DISCONNECT, so the will must be published.
            var dropped = new MqttClient();
            await dropped.ConnectAsync("127.0.0.1", mqttPort, "dropper", will: new MqttWill("devices/d1/status", Encoding.UTF8.GetBytes("offline")));
            await dropped.DisposeAsync();
            var gone = (await ReceiveAsync(watcher, 1))[0];
            Assert.Equal("devices/d1/status", gone.Topic);
            Assert.Equal("offline", Encoding.UTF8.GetString(gone.Payload));

            // Device that disconnects cleanly: its will is discarded.
            var tidy = new MqttClient();
            await tidy.ConnectAsync("127.0.0.1", mqttPort, "tidy", will: new MqttWill("devices/d2/status", Encoding.UTF8.GetBytes("offline")));
            await tidy.DisconnectAsync();

            await using var pinger = await ConnectWithRetryAsync(mqttPort, "pinger");
            await pinger.PublishAsync("devices/ping", Encoding.UTF8.GetBytes("now"), qos: 1);
            var next = (await ReceiveAsync(watcher, 1))[0];
            Assert.Equal("devices/ping", next.Topic);
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    [Fact]
    public async Task Qos2_publish_from_dotnet_is_delivered_once_to_a_dotnet_subscriber_through_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-qos2", Guid.NewGuid().ToString("N"));
        const int port = 18901, mqttPort = 18902;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString());
        try
        {
            await using var subscriber = await ConnectWithRetryAsync(mqttPort, "q2-sub");
            Assert.Equal(2, await subscriber.SubscribeAsync("exact/#", qos: 2));

            await using var publisher = await ConnectWithRetryAsync(mqttPort, "q2-pub");
            // PublishAsync at QoS 2 completes PUBREC, PUBREL, PUBCOMP before it returns.
            await publisher.PublishAsync("exact/once", Encoding.UTF8.GetBytes("exactly-once"), qos: 2);

            var message = (await ReceiveAsync(subscriber, 1))[0];
            Assert.Equal("exact/once", message.Topic);
            Assert.Equal("exactly-once", Encoding.UTF8.GetString(message.Payload));
            Assert.Equal(2, message.Qos);

            // Nothing else is queued for the subscriber: a later message is the next one received.
            await publisher.PublishAsync("exact/next", Encoding.UTF8.GetBytes("n"), qos: 1);
            var next = (await ReceiveAsync(subscriber, 1))[0];
            Assert.Equal("exact/next", next.Topic);
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    [Fact]
    public async Task Persistent_session_from_dotnet_keeps_subscription_and_queued_message_on_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-session", Guid.NewGuid().ToString("N"));
        const int port = 18911, mqttPort = 18912;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString());
        try
        {
            var device = new MqttClient();
            await device.ConnectAsync("127.0.0.1", mqttPort, "dot-session", cleanSession: false);
            Assert.False(device.SessionPresent, "first connection: no session yet");
            Assert.Equal(1, await device.SubscribeAsync("dev/#", qos: 1));
            await device.DisposeAsync(); // offline without DISCONNECT: the session stays

            await using (var sender = await ConnectWithRetryAsync(mqttPort, "dot-sender"))
            {
                await sender.PublishAsync("dev/later", Encoding.UTF8.GetBytes("queued"), qos: 1); // PUBACK: the server kept it
            }

            var back = new MqttClient();
            await back.ConnectAsync("127.0.0.1", mqttPort, "dot-session", cleanSession: false);
            await using (back)
            {
                Assert.True(back.SessionPresent, "reconnect with clean_session = 0 finds the session");
                var message = (await ReceiveAsync(back, 1))[0];
                Assert.Equal("dev/later", message.Topic);
                Assert.Equal("queued", Encoding.UTF8.GetString(message.Payload));
            }
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    [Fact]
    public async Task Mutual_tls_from_dotnet_with_a_ca_signed_client_certificate_on_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var dir = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-mtls", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var certPath = FixturePath("server.pem");
        var keyPath = FixturePath("server-key.pem");
        var caPath = FixturePath("ca.pem");
        // SChannel (Windows) only presents client certificates whose key is persisted: reload from PFX.
        using var clientCert = X509Certificate2.CreateFromPemFile(FixturePath("client.pem"), FixturePath("client-key.pem"));
        using var clientWithKey = X509CertificateLoader.LoadPkcs12(
            clientCert.Export(X509ContentType.Pfx), null,
            X509KeyStorageFlags.UserKeySet | X509KeyStorageFlags.Exportable);

        var data = Path.Combine(dir, "data");
        const int port = 18921, mqttPort = 18922;
        using var proc = Start(exe, data, port, mqttPort, "--mqtt-port", mqttPort.ToString(),
            "--mqtt-tls-cert", $"\"{certPath}\"", "--mqtt-tls-key", $"\"{keyPath}\"", "--mqtt-client-ca", $"\"{caPath}\"");
        try
        {
            // Without a client certificate the handshake is refused.
            var anonymous = new MqttClient();
            await Assert.ThrowsAnyAsync<Exception>(() => anonymous.ConnectAsync("127.0.0.1", mqttPort, "no-cert", useTls: true,
                serverCertificateValidation: ValidateAgainstTestCa));
            await anonymous.DisposeAsync();

            // With a certificate signed by the CA: connected and able to publish and subscribe.
            var device = await ConnectWithCertificateRetryAsync(mqttPort, "device-1", clientWithKey);
            await using (device)
            {
                Assert.Equal(0, await device.SubscribeAsync("mtls/#", qos: 0));
                await device.PublishAsync("mtls/ping", Encoding.UTF8.GetBytes("secure"), qos: 0);
                var message = (await ReceiveAsync(device, 1))[0];
                Assert.Equal("secure", Encoding.UTF8.GetString(message.Payload));
            }
        }
        finally
        {
            Cleanup(proc, data);
        }
    }

    private static async Task<MqttClient> ConnectWithCertificateRetryAsync(int port, string clientId, X509Certificate2 certificate)
    {
        for (var i = 0; ; i++)
        {
            var client = new MqttClient();
            try
            {
                await client.ConnectAsync("127.0.0.1", port, clientId, useTls: true, clientCertificate: certificate,
                    serverCertificateValidation: ValidateAgainstTestCa);
                return client;
            }
            catch (SocketException) when (i < 50)
            {
                await client.DisposeAsync();
                await Task.Delay(100);
            }
        }
    }

    [Fact]
    public async Task Persistent_session_from_dotnet_survives_a_kill_and_restart_of_the_rust_server()
    {
        var exe = RustServer();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-mqtt-restart", Guid.NewGuid().ToString("N"));
        using var first = Start(exe, data, 18941, 18942, "--mqtt-port", "18942");
        Process? second = null;
        try
        {
            var device = await ConnectPersistentWithRetryAsync(18942, "dot-restart");
            Assert.False(device.SessionPresent);
            Assert.Equal(1, await device.SubscribeAsync("rst/#", qos: 1));
            await device.DisposeAsync();

            await using (var sender = await ConnectWithRetryAsync(18942, "dot-restart-sender"))
            {
                await sender.PublishAsync("rst/while-down", Encoding.UTF8.GetBytes("queued"), qos: 1);
            }

            // The server is killed (no shutdown hook), then restarted on the same data directory.
            first.Kill(entireProcessTree: true);
            first.WaitForExit();

            second = Start(exe, data, 18943, 18944, "--mqtt-port", "18944");
            var back = await ConnectPersistentWithRetryAsync(18944, "dot-restart");
            await using (back)
            {
                Assert.True(back.SessionPresent, "session survived the restart");
                var message = (await ReceiveAsync(back, 1))[0];
                Assert.Equal("rst/while-down", message.Topic);
                Assert.Equal("queued", Encoding.UTF8.GetString(message.Payload));
            }
        }
        finally
        {
            if (second is not null) Cleanup(second, data);
            else if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    private static async Task<MqttClient> ConnectPersistentWithRetryAsync(int port, string clientId)
    {
        for (var i = 0; ; i++)
        {
            var client = new MqttClient();
            try
            {
                await client.ConnectAsync("127.0.0.1", port, clientId, cleanSession: false);
                return client;
            }
            catch (SocketException) when (i < 50)
            {
                await client.DisposeAsync();
                await Task.Delay(100);
            }
        }
    }
}
