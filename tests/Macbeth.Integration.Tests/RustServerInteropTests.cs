using System.Diagnostics;
using System.Text;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class RustServerInteropTests
{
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
        using var proc = Process.Start(new ProcessStartInfo(exe, $"--data \"{data}\" --port {port}") { UseShellExecute = false, CreateNoWindow = true });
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

    private static async Task<MacbethRustClient> ConnectWithRetryAsync(int port)
    {
        for (var i = 0; ; i++)
        {
            try { return await MacbethRustClient.ConnectAsync("127.0.0.1", port); }
            catch (System.Net.Sockets.SocketException) when (i < 50) { await Task.Delay(100); }
        }
    }
}
