using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

/// <summary>The same HTTP requests to the .NET and the Rust server must get the same answers. Build first: cargo build (in rust/).</summary>
public sealed class HttpParityTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-http-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static string Binary => Path.Combine(Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust")), "target", "debug", "macbeth-server.exe");

    /// <summary>What differs by nature: lease tokens, times, offsets of the two logs, and the wording of errors.</summary>
    private static void Normalize(JsonNode? node)
    {
        if (node is JsonArray list)
        {
            foreach (var item in list) Normalize(item);
        }
        else if (node is JsonObject map)
        {
            foreach (var name in new[] { "token", "expiresAtMs", "timestampMs", "offset", "offsets", "error", "logNextOffset", "watermark", "cursor", "doneAboveWatermark" })
            {
                map.Remove(name);
            }

            // The order of the members of an object does not matter.
            var members = map.ToList();
            map.Clear();
            foreach (var (name, value) in members.OrderBy(m => m.Key, StringComparer.Ordinal))
            {
                Normalize(value);
                map.Add(name, value);
            }
        }
    }

    private static void Strip(JsonNode? node, params string[] names)
    {
        if (node is JsonArray list)
        {
            foreach (var item in list) Strip(item, names);
        }
        else if (node is JsonObject map)
        {
            foreach (var name in names) map.Remove(name);
            foreach (var member in map) Strip(member.Value, names);
        }
    }

    private static async Task<List<string>> ScenarioAsync(HttpClient http)
    {
        var replies = new List<string>();
        var token = string.Empty;
        long generation = 0;

        async Task Send(HttpMethod method, string path, object? body = null, string? key = null)
        {
            using var request = new HttpRequestMessage(method, "/api/v1/" + path.Replace("{generation}", generation.ToString()));
            if (body is not null) request.Content = JsonContent.Create(body);
            if (key is not null) request.Headers.Add("X-Api-Key", key);
            using var response = await http.SendAsync(request);
            var text = await response.Content.ReadAsStringAsync();
            JsonNode? node = text.Length > 0 && response.Content.Headers.ContentType?.MediaType?.Contains("json") == true ? JsonNode.Parse(text) : null;
            if (node is JsonArray { Count: > 0 } leases && leases[0] is JsonObject first && first["token"] is { } t) token = t.GetValue<string>();
            if (node is JsonObject assigned && assigned["generation"] is { } g) generation = g.GetValue<long>();
            Normalize(node);
            // A stream reads the main log, where the two servers number records differently.
            if (path.StartsWith("streams/", StringComparison.Ordinal)) Strip(node, "nextOffset", "committed", "lag");
            replies.Add($"{method} {path} -> {(int)response.StatusCode} {node?.ToJsonString()}");
        }

        var get = HttpMethod.Get;
        var post = HttpMethod.Post;
        await Send(post, "queues", new { name = "all" });
        await Send(post, "queues", new { name = "orders", maxDeliveries = 1, leaseSeconds = 30, rules = new[] { new { type = "Topic", pattern = "orders/#" }, new { type = "Direct", pattern = "orders/new" } } });
        await Send(get, "queues");
        await Send(post, "messages", new { topic = "orders/new", payload = "caffè \"1\"\n" });
        await Send(post, "messages", new { topic = "other", payload = "2" });
        await Send(get, "queues/orders/stats");
        await Send(post, "queues/orders/dequeue?max=10");
        await Send(post, "queues/orders/nack", new { token, delaySeconds = 0 });
        await Send(get, "queues/orders/dlq");
        await Send(post, "queues/orders/dlq/replay?max=10");
        await Send(post, "queues/orders/dequeue?max=10&waitSeconds=1");
        await Send(post, "queues/orders/ack", new { token });
        await Send(post, "queues/orders/ack", new { token });
        await Send(post, "queues/all/dequeue?max=10");
        await Send(get, "queues/none/stats");

        await Send(post, "exchanges", new { name = "events", type = "Fanout" });
        await Send(post, "exchanges", new { name = "by-topic", type = "Topic" });
        await Send(get, "exchanges");
        await Send(post, "exchanges/events/bindings", new { queue = "orders", pattern = "x" });
        await Send(get, "exchanges/events/bindings");
        await Send(post, "exchanges/events/messages", new { routingKey = "a/b", payload = "3" });
        await Send(HttpMethod.Delete, "exchanges/events/bindings?queue=orders&pattern=x");
        await Send(HttpMethod.Delete, "exchanges/events/bindings?queue=orders&pattern=x");

        await Send(post, "partitioned", new { name = "readings", partitions = 1 });
        await Send(get, "partitioned");
        await Send(post, "partitioned/readings/messages", new { key = "k 1", payload = "first", producerId = "p", sequence = 1 });
        await Send(post, "partitioned/readings/messages", new { key = "k 1", payload = "first", producerId = "p", sequence = 1 });
        await Send(post, "partitioned/readings/groups/g/members/a", new { sessionTimeoutMs = 20000 });
        await Send(get, "partitioned/readings/groups/g/members/a/records?generation={generation}&max=10");
        await Send(post, "partitioned/readings/groups/g/commit", new { member = "a", generation, partition = 0, nextOffset = 1 });
        await Send(post, "partitioned/readings/groups/g/commit", new { member = "a", generation = generation + 7, partition = 0, nextOffset = 1 });
        await Send(get, "partitioned/readings/groups/g/lag");
        await Send(HttpMethod.Put, "partitioned/readings/partitions", new { partitions = 3 });
        await Send(HttpMethod.Delete, "partitioned/readings/groups/g/members/a");
        await Send(get, "partitioned/nothing/groups/g/lag");

        var transaction = new { messages = new[] { new { topic = "audit", payload = "a" } }, partitioned = new[] { new { topic = "readings", payload = "t", key = "k" } }, producerId = "web", sequence = 1 };
        // The rules of a queue take what comes in any way, not only through POST /messages.
        await Send(post, "queues", new { name = "audit-log", rules = new[] { new { type = "Direct", pattern = "audit" } } });
        await Send(post, "transactions", transaction);
        await Send(post, "transactions", transaction);
        await Send(post, "queues/audit-log/dequeue?max=10");
        await Send(get, "health");

        // Streams, retained messages, ACL, services, tenant state and maintenance.
        await Send(post, "streams", new { name = "orders-log", rules = new[] { new { type = "Topic", pattern = "shop/#" } } });
        await Send(get, "streams");
        await Send(post, "messages", new { topic = "shop/a", payload = "one", key = "k1" });
        await Send(post, "messages", new { topic = "other", payload = "not-in-the-stream" });
        await Send(post, "messages", new { topic = "shop/b", payload = "two", retain = true, key = "k2" });
        await Send(get, "streams/orders-log/read?group=g&max=10");
        await Send(get, "streams/orders-log/groups");
        await Send(post, "streams/orders-log/commit", new { group = "g", nextOffset = 1000000 });
        await Send(get, "streams/orders-log/read?group=g&max=10");
        await Send(get, "streams/orders-log/groups");
        await Send(post, "streams/orders-log/seek", new { group = "g", timestampMs = 0 });
        await Send(get, "streams/orders-log/read?group=g&max=1");
        await Send(get, "streams/nothing/read?group=g");
        await Send(get, "retained?filter=shop/%23");
        await Send(post, "messages", new { topic = "shop/b", payload = "", retain = true });
        await Send(get, "retained?filter=shop/%23");
        await Send(get, "queues/all/stats");

        await Send(post, "acl", new { user = "eve", action = "Publish", topicFilter = "secret/#", allow = false });
        await Send(get, "acl");
        await Send(HttpMethod.Delete, "acl?user=eve&action=Publish&topicFilter=secret/%23");
        await Send(HttpMethod.Delete, "acl?user=eve&action=Publish&topicFilter=secret/%23");

        var seen = DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "+00:00";
        foreach (var (instance, lastSeen) in new[] { ("i2", seen), ("i1", "2020-01-01T00:00:00+00:00") })
        {
            var status = JsonSerializer.Serialize(new { tenant = "acme", service = "billing", instance, status = "online", lastSeenUtc = lastSeen });
            await Send(post, "messages", new { topic = $"tenants/acme/services/billing/{instance}/status", payload = status, retain = true });
        }

        // The time of the live instance is that of this run: only what it says about it is compared.
        await Send(get, "services?tenant=acme");
        replies[^1] = replies[^1].Replace(seen.Replace("+", "\\u002B"), "now").Replace(seen, "now");
        await Send(get, "services?tenant=nobody");

        await Send(post, "state/presence/d1", new { tenant = "acme", ttlSeconds = 60 });
        await Send(get, "state/presence/d1?tenant=acme");
        await Send(get, "state/presence/d1?tenant=other");
        await Send(HttpMethod.Delete, "state/presence/d1?tenant=acme");
        await Send(get, "state/presence/d1?tenant=acme");
        await Send(post, "state/dedup", new { tenant = "acme", key = "m1" });
        await Send(post, "state/dedup", new { tenant = "acme", key = "m1" });
        for (var i = 0; i < 3; i++) await Send(post, "state/ratelimit", new { tenant = "acme", key = "api", limit = 2, windowSeconds = 60 });
        await Send(get, "state/shadow/d1?tenant=acme");
        await Send(HttpMethod.Put, "state/shadow/d1/reported", new { tenant = "acme", json = "{\"t\":1}" });
        await Send(HttpMethod.Put, "state/shadow/d1/desired", new { tenant = "acme", json = "{\"t\":2}" });
        await Send(get, "state/shadow/d1?tenant=acme");

        await Send(post, "state/locks/l1", new { tenant = "acme", owner = "a" });
        await Send(post, "state/locks/l1", new { tenant = "acme", owner = "b", ttlSeconds = 30 });
        await Send(get, "state/locks/l1?tenant=acme");
        await Send(HttpMethod.Delete, "state/locks/l1?tenant=acme&owner=b");
        await Send(HttpMethod.Delete, "state/locks/l1?tenant=acme&owner=a");
        await Send(get, "state/locks/l1?tenant=acme");

        await Send(post, "queues", new { name = "short", rules = new[] { new { type = "Direct", pattern = "short" } } });
        await Send(post, "messages", new { topic = "short", payload = "s" });
        await Send(post, "queues/short/dequeue?leaseSeconds=1");
        await Task.Delay(1200);
        await Send(post, "admin/maintenance");
        await Send(get, "queues/short/stats");
        await Send(post, "queues/short/dequeue");
        return replies;
    }

    [Fact]
    public async Task A_rust_cluster_takes_http_writes_on_the_leader_and_followers_say_so()
    {
        if (!File.Exists(Binary)) return;

        var servers = new List<Process>();
        File.WriteAllText(Path.Combine(_root, "admin"), "http-admin-key-0123456789");
        using var http = new HttpClient();
        http.DefaultRequestHeaders.Add("X-Api-Key", "http-admin-key-0123456789");
        try
        {
            for (var i = 0; i < 3; i++)
            {
                var peers = string.Join(' ', new[] { 0, 1, 2 }.Where(o => o != i).Select(o => $"--cluster-peer n{o}=127.0.0.1:{19320 + o}"));
                var start = new ProcessStartInfo(Binary,
                    $"--data \"{Path.Combine(_root, "r" + i)}\" --port {19310 + i} --mqtt-port 0 --http-port {19330 + i} --api-key-file \"{Path.Combine(_root, "admin")}\" --cluster-id n{i} --cluster-listen 127.0.0.1:{19320 + i} {peers}")
                { UseShellExecute = false, CreateNoWindow = true };
                start.Environment["MACBETH_CLUSTER_TOKEN"] = "http-cluster-token-0123456789";
                servers.Add(Process.Start(start)!);
            }

            var leader = -1;
            for (var attempt = 0; leader < 0; attempt++)
            {
                Assert.DoesNotContain(servers, s => s.HasExited);
                Assert.True(attempt < 100, "no leader");
                await Task.Delay(100);
                for (var i = 0; i < 3 && leader < 0; i++)
                {
                    try
                    {
                        var status = await http.GetFromJsonAsync<JsonElement>($"http://127.0.0.1:{19330 + i}/cluster");
                        if (status.GetProperty("role").GetString()!.Equals("leader", StringComparison.OrdinalIgnoreCase)) leader = i;
                    }
                    catch (HttpRequestException)
                    {
                        // not up yet
                    }
                }
            }

            var url = $"http://127.0.0.1:{19330 + leader}/api/v1";
            (await http.PostAsJsonAsync($"{url}/queues", new { name = "jobs" })).EnsureSuccessStatusCode();
            (await http.PostAsJsonAsync($"{url}/messages", new { topic = "t/a", payload = "one" })).EnsureSuccessStatusCode();
            var follower = $"http://127.0.0.1:{19330 + (leader + 1) % 3}/api/v1";
            var refused = await http.PostAsJsonAsync($"{follower}/messages", new { topic = "t/a", payload = "two" });
            Assert.Equal(HttpStatusCode.ServiceUnavailable, refused.StatusCode);
            Assert.Contains("n" + leader, await refused.Content.ReadAsStringAsync());
            for (var attempt = 0; ; attempt++)
            {
                var stats = await http.GetFromJsonAsync<JsonElement>($"{follower}/queues/jobs/stats");
                if (stats.GetProperty("ready").GetInt32() == 1) break;
                Assert.True(attempt < 100, "the follower never got the message");
                await Task.Delay(100);
            }

            var leases = await (await http.PostAsync($"{url}/queues/jobs/dequeue?max=5", null)).Content.ReadFromJsonAsync<JsonElement>();
            Assert.Equal("one", Assert.Single(leases.EnumerateArray()).GetProperty("payload").GetString());

            // Permissions changed on the leader are on the followers, which do not take changes themselves.
            var rule = new { user = "u", action = "Publish", topicFilter = "secret/#", allow = false };
            (await http.PostAsJsonAsync($"{url}/acl", rule)).EnsureSuccessStatusCode();
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await http.PostAsJsonAsync($"{follower}/acl", rule)).StatusCode);
            for (var attempt = 0; !(await http.GetStringAsync($"{follower}/acl")).Contains("secret/#"); attempt++)
            {
                Assert.True(attempt < 100, "the follower never got the rule");
                await Task.Delay(100);
            }

            // Streams, their offsets and retained messages are on every node, and stay when the leader is gone.
            (await http.PostAsJsonAsync($"{url}/streams", new { name = "kept", rules = new[] { new { type = "Topic", pattern = "k/#" } } })).EnsureSuccessStatusCode();
            (await http.PostAsJsonAsync($"{url}/messages", new { topic = "k/1", payload = "first", retain = true, key = "a key" })).EnsureSuccessStatusCode();
            (await http.PostAsJsonAsync($"{url}/messages", new { topic = "k/2", payload = "second" })).EnsureSuccessStatusCode();
            var read = await http.GetFromJsonAsync<JsonElement>($"{url}/streams/kept/read?group=g&max=1");
            (await http.PostAsJsonAsync($"{url}/streams/kept/commit", new { group = "g", nextOffset = read.GetProperty("nextOffset").GetInt64() })).EnsureSuccessStatusCode();

            servers[leader].Kill(entireProcessTree: true);
            var survivor = (leader + 1) % 3;
            var next = -1;
            for (var attempt = 0; next < 0; attempt++)
            {
                Assert.True(attempt < 100, "no new leader");
                await Task.Delay(100);
                var status = await http.GetFromJsonAsync<JsonElement>($"http://127.0.0.1:{19330 + survivor}/cluster");
                if (status.GetProperty("leader").ValueKind == JsonValueKind.String && status.GetProperty("leader").GetString() != "n" + leader)
                {
                    next = int.Parse(status.GetProperty("leader").GetString()![1..]);
                }
            }

            url = $"http://127.0.0.1:{19330 + next}/api/v1";
            Assert.Contains("secret/#", await http.GetStringAsync($"{url}/acl"));
            var retained = await http.GetFromJsonAsync<JsonElement>($"{url}/retained?filter=k/%23");
            var kept = Assert.Single(retained.EnumerateArray());
            Assert.Equal("first", kept.GetProperty("payload").GetString());
            Assert.Equal("a key", kept.GetProperty("key").GetString());
            read = await http.GetFromJsonAsync<JsonElement>($"{url}/streams/kept/read?group=g&max=10");
            Assert.Equal("second", Assert.Single(read.GetProperty("records").EnumerateArray()).GetProperty("payload").GetString());
        }
        finally
        {
            foreach (var server in servers)
            {
                if (!server.HasExited) server.Kill(entireProcessTree: true);
                server.WaitForExit();
                server.Dispose();
            }
        }
    }

    [Fact]
    public async Task Rules_of_a_rust_queue_take_mqtt_and_line_publishes()
    {
        if (!File.Exists(Binary)) return;

        const int port = 19295;
        using var process = Process.Start(new ProcessStartInfo(Binary,
            $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port {port + 1} --http-port {port + 2} --allow-anonymous")
        { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port + 2}") };
            for (var i = 0; ; i++)
            {
                try
                {
                    (await http.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                    break;
                }
                catch (HttpRequestException) when (i < 50)
                {
                    await Task.Delay(100);
                }
            }

            (await http.PostAsJsonAsync("/api/v1/queues", new { name = "readings", rules = new[] { new { type = "Topic", pattern = "sensors/#" } } })).EnsureSuccessStatusCode();
            await using (var device = new Macbeth.Protocol.Mqtt.MqttClient())
            {
                await device.ConnectAsync("127.0.0.1", port + 1, "device");
                await device.PublishAsync("sensors/room1", "by-mqtt"u8.ToArray(), qos: 1);
            }

            await using (var line = await Macbeth.Sdk.MacbethRustClient.ConnectAsync("127.0.0.1", port))
            {
                await line.PublishAsync("sensors/room2", "by-line"u8.ToArray());
                await line.PublishAsync("elsewhere", "not-taken"u8.ToArray());
            }

            var leases = await (await http.PostAsync("/api/v1/queues/readings/dequeue?max=10", null)).Content.ReadFromJsonAsync<JsonElement>();
            Assert.Equal(["by-mqtt", "by-line"], leases.EnumerateArray().Select(l => l.GetProperty("payload").GetString()!).ToArray());
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
        }
    }

    [Fact]
    public async Task The_rust_http_api_serves_tls_also_for_large_bodies()
    {
        if (!File.Exists(Binary)) return;

        const int port = 19298;
        using var process = Process.Start(new ProcessStartInfo(Binary,
            $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port 0 --http-port {port + 1} --allow-anonymous --http-tls-cert \"{RustMqttInteropTests.FixturePath("server.pem")}\" --http-tls-key \"{RustMqttInteropTests.FixturePath("server-key.pem")}\"")
        { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            using var authority = System.Security.Cryptography.X509Certificates.X509CertificateLoader.LoadCertificateFromFile(RustMqttInteropTests.FixturePath("ca.pem"));
            using var handler = new SocketsHttpHandler();
            handler.SslOptions.CertificateChainPolicy = new System.Security.Cryptography.X509Certificates.X509ChainPolicy
            {
                TrustMode = System.Security.Cryptography.X509Certificates.X509ChainTrustMode.CustomRootTrust,
                RevocationMode = System.Security.Cryptography.X509Certificates.X509RevocationMode.NoCheck,
            };
            handler.SslOptions.CertificateChainPolicy.CustomTrustStore.Add(authority);
            using var http = new HttpClient(handler) { BaseAddress = new Uri($"https://localhost:{port + 1}") };
            for (var i = 0; ; i++)
            {
                try
                {
                    (await http.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                    break;
                }
                catch (HttpRequestException) when (i < 20)
                {
                    await Task.Delay(100);
                }
            }

            var large = new string('x', 600_000);
            (await http.PostAsJsonAsync("/api/v1/queues", new { name = "big" })).EnsureSuccessStatusCode();
            (await http.PostAsJsonAsync("/api/v1/messages", new { topic = "t/big", payload = large })).EnsureSuccessStatusCode();
            var leases = await (await http.PostAsync("/api/v1/queues/big/dequeue", null)).Content.ReadFromJsonAsync<JsonElement>();
            Assert.Equal(large, Assert.Single(leases.EnumerateArray()).GetProperty("payload").GetString());
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
        }
    }

    [Fact]
    public async Task The_two_servers_answer_the_same()
    {
        if (!File.Exists(Binary)) return;

        using var broker = new MacbethBroker(Path.Combine(_root, "net"));
        var keys = new ApiKeyStore();
        var admin = keys.Create(ApiRole.Admin);
        var reader = keys.Create(ApiRole.Reader);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(new ProcessCommandRunner());
        var store = new Macbeth.State.Redis.InMemoryStateStore();
        builder.Services.AddSingleton<Macbeth.Core.State.IPresenceStore>(store);
        builder.Services.AddSingleton<Macbeth.Core.State.IDeduplicationStore>(store);
        builder.Services.AddSingleton<Macbeth.Core.State.IRateLimiter>(store);
        builder.Services.AddSingleton<Macbeth.Core.State.ILockStore>(store);
        builder.Services.AddSingleton<Macbeth.Core.State.IDeviceShadowStore>(store);
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        app.MapMacbethState();
        await app.StartAsync();

        const int port = 19293;
        const string rustAdmin = "http-admin-key-0123456789";
        const string rustReader = "http-reader-key-0123456789";
        File.WriteAllText(Path.Combine(_root, "admin"), rustAdmin);
        File.WriteAllText(Path.Combine(_root, "reader"), rustReader);
        using var process = Process.Start(new ProcessStartInfo(Binary,
            $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port 0 --http-port {port + 1} --api-key-file \"{Path.Combine(_root, "admin")}\" --api-reader-key-file \"{Path.Combine(_root, "reader")}\"")
        { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            using var rust = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port + 1}") };
            for (var i = 0; ; i++)
            {
                try
                {
                    (await rust.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                    break;
                }
                catch (HttpRequestException) when (i < 50)
                {
                    await Task.Delay(100);
                }
            }

            using var net = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
            net.DefaultRequestHeaders.Add("X-Api-Key", admin);
            rust.DefaultRequestHeaders.Add("X-Api-Key", rustAdmin);
            var expected = await ScenarioAsync(net);
            var actual = await ScenarioAsync(rust);
            Assert.Equal(string.Join('\n', expected), string.Join('\n', actual));

            // The last samples, which the charts of the administration pages show.
            var lagged = new List<string>();
            foreach (var http in new[] { net, rust })
            {
                (await http.PostAsJsonAsync("/api/v1/queues", new { name = "charted", rules = new[] { new { type = "Direct", pattern = "charted" } } })).EnsureSuccessStatusCode();
                for (var i = 0; i < 3; i++) (await http.PostAsJsonAsync("/api/v1/messages", new { topic = "charted", payload = "c" })).EnsureSuccessStatusCode();
                var sample = default(JsonElement);
                for (var attempt = 0; ; attempt++)
                {
                    var history = await http.GetFromJsonAsync<JsonElement>("/api/v1/metrics/history");
                    sample = history[history.GetArrayLength() - 1];
                    if (sample.GetProperty("queues").TryGetProperty("charted", out var q) && q.GetProperty("ready").GetInt32() == 3) break;
                    Assert.True(attempt < 60, "no sample shows the three messages: " + sample);
                    await Task.Delay(200);
                }

                Assert.Equal(["delayed", "dead", "leased", "ready"], sample.GetProperty("queues").GetProperty("charted").EnumerateObject().Select(m => m.Name).OrderBy(n => n is "delayed" ? 0 : n is "dead" ? 1 : n is "leased" ? 2 : 3));
                Assert.True(sample.GetProperty("timeMs").GetInt64() > 0);
                Assert.True(sample.GetProperty("messages").GetInt64() >= 3);
                Assert.True(sample.GetProperty("memoryBytes").GetInt64() > 1_000_000);
                Assert.InRange(sample.GetProperty("cpuPercent").GetDouble(), 0, 100);
                Assert.Equal(0, sample.GetProperty("mqttSessions").GetInt32());
                lagged.Add(string.Join(',', sample.GetProperty("lag").EnumerateObject().Select(m => m.Name).Order(StringComparer.Ordinal)));
            }

            Assert.Contains("orders-log / g", lagged[0]);
            Assert.Equal(lagged[0], lagged[1]);

            // Keys: none, wrong, and one that may only read.
            foreach (var (http, readerKey) in new[] { (net, reader), (rust, rustReader) })
            {
                http.DefaultRequestHeaders.Remove("X-Api-Key");
                Assert.Equal(HttpStatusCode.Unauthorized, (await http.GetAsync("/api/v1/queues")).StatusCode);
                http.DefaultRequestHeaders.Add("X-Api-Key", "not-a-key-0123456789");
                Assert.Equal(HttpStatusCode.Unauthorized, (await http.GetAsync("/api/v1/queues")).StatusCode);
                http.DefaultRequestHeaders.Remove("X-Api-Key");
                http.DefaultRequestHeaders.Add("X-Api-Key", readerKey);
                Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/api/v1/queues")).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await http.PostAsJsonAsync("/api/v1/queues", new { name = "x" })).StatusCode);
            }

            // The metrics carry the same names.
            var metrics = await rust.GetStringAsync("/api/v1/metrics");
            Assert.Contains("macbeth_queue_ready{queue=\"orders\"}", metrics);
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
        }
    }
}
