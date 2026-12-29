using System.Diagnostics;
using System.Text;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class RustServerInteropTests
{
    private sealed class SyncProgress(List<int> sink) : IProgress<int>
    {
        public void Report(int value) => sink.Add(value);
    }

    [Fact]
    public async Task Dotnet_client_publishes_and_reads_from_the_rust_server()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe))
        {
            // Build the Rust server first: cargo build -p macbeth-server (in rust/). Without it the interop check is skipped.
            return;
        }

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-interop", Guid.NewGuid().ToString("N"));
        const int port = 18841;
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true });
        try
        {
            await using MacbethRustClient? client = await ConnectWithRetryAsync(port);
            await client!.PingAsync();
            var offset = await client.PublishAsync("sensors/room1", Encoding.UTF8.GetBytes("21.5"));
            var records = await client.ReadAsync(offset, 10);

            var record = Assert.Single(records);
            Assert.Equal("sensors/room1", record.Topic);
            Assert.Equal("21.5", Encoding.UTF8.GetString(record.Payload));
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    [Fact]
    public async Task Dotnet_client_runs_a_work_queue_on_the_rust_server()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe)) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-queue", Guid.NewGuid().ToString("N"));
        const int port = 18842;
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true });
        try
        {
            await using var client = await ConnectWithRetryAsync(port);
            Assert.True(await client.CreateQueueAsync("orders", maxDeliveries: 3, leaseMs: 30000));
            Assert.False(await client.CreateQueueAsync("orders"));

            await client.QueueEnqueueAsync("orders", "orders/created", Encoding.UTF8.GetBytes("order-1"));
            var first = Assert.Single(await client.QueueDequeueAsync("orders", 1));
            Assert.Equal(1, first.Attempt);
            Assert.Equal("order-1", Encoding.UTF8.GetString(first.Payload));
            Assert.True(await client.QueueNackAsync("orders", first.Token, delayMs: 0));

            var second = Assert.Single(await client.QueueDequeueAsync("orders", 1));
            Assert.Equal(2, second.Attempt);
            Assert.True(await client.QueueAckAsync("orders", second.Token));
            Assert.False(await client.QueueAckAsync("orders", second.Token));

            var stats = await client.QueueStatsAsync("orders");
            Assert.Equal(0, stats.Ready + stats.Leased + stats.Delayed);
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    private static async Task<MacbethRustClient> ConnectWithRetryAsync(int port)
    {
        for (var i = 0; ; i++)
        {
            try { return await MacbethRustClient.ConnectAsync("127.0.0.1", port); }
            catch (System.Net.Sockets.SocketException) when (i < 50) { await Task.Delay(100); }
        }
    }

    [Fact]
    public async Task Dotnet_client_bulk_publishes_with_progress_to_the_rust_server()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe))
        {
            return; // build the Rust server first: cargo build -p macbeth-server
        }

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-bulk", Guid.NewGuid().ToString("N"));
        const int port = 18831;
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true });
        try
        {
            await using MacbethRustClient? client = await ConnectWithRetryAsync(port);
            var payloads = Enumerable.Range(0, 2500).Select(i => Encoding.UTF8.GetBytes($"reading-{i}")).ToList();
            var reports = new List<int>();
            // Synchronous progress: Progress<T> would post each report to the captured context, which may run later.
            var result = await client!.BulkPublishAsync("sensors/bulk", payloads, new SyncProgress(reports));

            Assert.Equal(2500, result.Stored);
            Assert.Equal(0, result.Rejected);
            Assert.Equal(0, result.FirstOffset);
            Assert.Equal(2499, result.LastOffset);
            Assert.Equal(new[] { 1000, 2000 }, reports);

            // The connection is still in step after the bulk.
            await client.PingAsync();
            var last = await client.ReadAsync(2499, 1);
            Assert.Equal("reading-2499", Encoding.UTF8.GetString(Assert.Single(last).Payload));
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    [Fact]
    public async Task Dotnet_client_reads_from_a_time_on_the_rust_server()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        if (!File.Exists(exe))
        {
            return; // build the Rust server first: cargo build -p macbeth-server
        }

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-readat", Guid.NewGuid().ToString("N"));
        const int port = 18832;
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true });
        try
        {
            await using MacbethRustClient? client = await ConnectWithRetryAsync(port);
            var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            await client!.PublishAsync("time/a", Encoding.UTF8.GetBytes("first"));
            await Task.Delay(20);
            var mark = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            await client.PublishAsync("time/b", Encoding.UTF8.GetBytes("second"));
            await client.PublishAsync("time/c", Encoding.UTF8.GetBytes("third"));

            var from = await client.ReadAtAsync(mark, 10);
            Assert.Equal(new[] { "second", "third" }, from.Select(r => Encoding.UTF8.GetString(r.Payload)));
            Assert.True(from[0].TimestampMs >= mark);

            var all = await client.ReadAtAsync(before - 1000, 10);
            Assert.Equal(3, all.Count);
            Assert.Empty(await client.ReadAtAsync(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 60_000, 10));
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    private static string? Server()
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust"));
        var exe = Path.Combine(root, "target", "debug", "macbeth-server.exe");
        return File.Exists(exe) ? exe : null; // build it first: cargo build -p macbeth-server
    }

    [Fact]
    public async Task Dotnet_client_uses_token_and_tls_on_the_rust_line_protocol()
    {
        var exe = Server();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-secure", Guid.NewGuid().ToString("N"));
        const int port = 18833;
        const string token = "interop-token-0123456789";
        var start = new ProcessStartInfo(exe,
            $"--data \"{data}\" --port {port} --mqtt-port 0 --tls-cert \"{RustMqttInteropTests.FixturePath("server.pem")}\" --tls-key \"{RustMqttInteropTests.FixturePath("server-key.pem")}\"")
        { UseShellExecute = false, CreateNoWindow = true };
        start.Environment["MACBETH_TOKEN"] = token;
        using var proc = Process.Start(start)!;
        try
        {
            var options = new RustConnectionOptions(token, UseTls: true, RustMqttInteropTests.ValidateAgainstTestCa);
            MacbethRustClient? client = null;
            for (var i = 0; client is null; i++)
            {
                try { client = await MacbethRustClient.ConnectAsync("127.0.0.1", port, options); }
                catch (System.Net.Sockets.SocketException) when (i < 50) { await Task.Delay(100); }
            }
            await using (client)
            {
                var offset = await client.PublishAsync("secure/a", Encoding.UTF8.GetBytes("secret"));
                var record = Assert.Single(await client.ReadAsync(offset, 1));
                Assert.Equal("secret", Encoding.UTF8.GetString(record.Payload));
            }

            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                MacbethRustClient.ConnectAsync("127.0.0.1", port, options with { Token = "wrong-token-0123456789" }));
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    [Fact]
    public void Rust_server_refuses_to_listen_on_the_network_without_authentication()
    {
        var exe = Server();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-open", Guid.NewGuid().ToString("N"));
        var start = new ProcessStartInfo(exe, $"--data \"{data}\" --bind 0.0.0.0 --port 18834 --mqtt-port 0")
        { UseShellExecute = false, CreateNoWindow = true, RedirectStandardError = true };
        start.Environment.Remove("MACBETH_TOKEN");
        using var proc = Process.Start(start)!;
        try
        {
            Assert.True(proc.WaitForExit(10_000), "the server must stop instead of serving");
            Assert.NotEqual(0, proc.ExitCode);
            Assert.Contains("without authentication", proc.StandardError.ReadToEnd());
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    [Fact]
    public async Task Dotnet_client_uses_partitions_and_consumer_groups_on_the_rust_server()
    {
        var exe = Server();
        if (exe is null) return;

        var data = Path.Combine(Path.GetTempPath(), "macbeth-rust-part", Guid.NewGuid().ToString("N"));
        const int port = 18835;
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port} --mqtt-port 0") { UseShellExecute = false, CreateNoWindow = true })!;
        try
        {
            await using var client = await ConnectWithRetryAsync(port);
            await client.CreateQueueAsync("eu", 3, 30_000);
            await client.DeclareExchangeAsync("sales", "topic");
            await client.BindAsync("sales", "eu", "eu/#");
            Assert.Equal(1, await client.PublishToExchangeAsync("sales", "eu/it", Encoding.UTF8.GetBytes("x")));
            Assert.Equal("eu/it", Assert.Single(await client.QueueDequeueAsync("eu", 10)).Topic);
            Assert.True(await client.UnbindAsync("sales", "eu", "eu/#"));

            await client.CreatePartitionedTopicAsync("orders", 4);
            var first = await client.PublishPartitionedAsync("orders", Encoding.UTF8.GetBytes("v1"), "device-7", "p1", 1);
            Assert.Equal((int)(PartitionedTopicHash("device-7") % 4), first.Partition);
            Assert.True((await client.PublishPartitionedAsync("orders", Encoding.UTF8.GetBytes("v1"), "device-7", "p1", 1)).Duplicate);

            var assignment = await client.JoinGroupAsync("orders", "billing", "a");
            Assert.Equal([0, 1, 2, 3], assignment.Partitions);
            var record = Assert.Single(await client.PollGroupAsync("orders", "billing", "a", assignment.Generation, 10));
            Assert.Equal("device-7", record.Key);
            await client.CommitPartitionAsync("orders", "billing", "a", assignment.Generation, record.Partition, record.Offset + 1);
            Assert.Empty(await client.PollGroupAsync("orders", "billing", "a", assignment.Generation, 10));

            await client.JoinGroupAsync("orders", "billing", "b");
            await Assert.ThrowsAsync<InvalidOperationException>(() => client.PollGroupAsync("orders", "billing", "a", assignment.Generation, 10));
            var rebalanced = await client.HeartbeatAsync("orders", "billing", "a");
            Assert.Equal([0, 1], rebalanced.Partitions);

            var transaction = new RustTransaction().Publish("audit", "a"u8.ToArray()).PublishToTopic("orders", "v2"u8.ToArray(), "device-7");
            var done = await client.CommitTransactionAsync(transaction, "t1", 1);
            Assert.Equal((first.Partition, first.Offset + 1), Assert.Single(done.Partitioned));
            Assert.Single(done.Offsets);
            Assert.True((await client.CommitTransactionAsync(transaction, "t1", 1)).Duplicate);
            await Assert.ThrowsAsync<InvalidOperationException>(() => client.CommitTransactionAsync(
                new RustTransaction().CommitOffset("orders", "billing", "a", rebalanced.Generation + 1, 0, 0)));
            await client.PingAsync(); // the connection stays usable after a refusal
        }
        finally
        {
            if (!proc.HasExited) proc.Kill(entireProcessTree: true);
            proc.WaitForExit();
            if (Directory.Exists(data)) Directory.Delete(data, recursive: true);
        }
    }

    private static uint PartitionedTopicHash(string key) => Macbeth.Delivery.PartitionedTopic.KeyHash(key);
}
