using System.Net.Sockets;
using System.Text;

namespace Macbeth.Sdk;

/// <summary>A record read from the Rust server's log.</summary>
public sealed record RustRecord(long Offset, long TimestampMs, string Topic, byte[] Payload);

/// <summary>
/// Client for the Rust MACBETH server (macbeth-server). It speaks the server's line protocol over TCP:
/// <c>PING</c>, <c>PUB topic base64</c> and <c>READ from max</c>. Use it when the broker is the Rust server, not the MQTT broker.
/// </summary>
public sealed class MacbethRustClient : IAsyncDisposable
{
    private readonly TcpClient _tcp;
    private readonly StreamReader _reader;
    private readonly StreamWriter _writer;
    private readonly SemaphoreSlim _gate = new(1, 1);

    private MacbethRustClient(TcpClient tcp)
    {
        _tcp = tcp;
        var stream = tcp.GetStream();
        _reader = new StreamReader(stream, Encoding.UTF8, leaveOpen: true);
        _writer = new StreamWriter(stream, new UTF8Encoding(false)) { AutoFlush = true, NewLine = "\n" };
    }

    /// <summary>Connects to a Rust server, for example <c>ConnectAsync("127.0.0.1", 1884)</c>.</summary>
    public static async Task<MacbethRustClient> ConnectAsync(string host, int port, CancellationToken ct = default)
    {
        var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(host, port, ct);
        return new MacbethRustClient(tcp);
    }

    public async Task PingAsync(CancellationToken ct = default)
    {
        var reply = await SendAsync("PING", ct);
        if (reply != "PONG") throw new InvalidOperationException($"Unexpected reply to PING: {reply}");
    }

    /// <summary>Appends a message and returns its offset. Topic must be a concrete topic name, not a filter.</summary>
    public async Task<long> PublishAsync(string topic, byte[] payload, CancellationToken ct = default)
    {
        var reply = await SendAsync($"PUB {topic} {Convert.ToBase64String(payload)}", ct);
        if (reply.StartsWith("OK ", StringComparison.Ordinal) && long.TryParse(reply.AsSpan(3), out var offset)) return offset;
        throw new InvalidOperationException($"Publish failed: {reply}");
    }

    /// <summary>Reads up to <paramref name="max"/> records starting at <paramref name="from"/> (the server caps this at 10,000).</summary>
    public async Task<IReadOnlyList<RustRecord>> ReadAsync(long from, int max = 100, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync($"READ {from} {max}");
            var records = new List<RustRecord>();
            while (true)
            {
                var line = await _reader.ReadLineAsync(ct) ?? throw new IOException("Connection closed by the server.");
                if (line == "END") return records;
                var parts = line.Split(' ', 4);
                if (parts.Length != 4) throw new InvalidOperationException($"Malformed record: {line}");
                records.Add(new RustRecord(long.Parse(parts[0]), long.Parse(parts[1]), parts[2], Convert.FromBase64String(parts[3])));
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<string> SendAsync(string command, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync(command);
            return await _reader.ReadLineAsync(ct) ?? throw new IOException("Connection closed by the server.");
        }
        finally
        {
            _gate.Release();
        }
    }

    public ValueTask DisposeAsync()
    {
        _gate.Dispose();
        _tcp.Dispose();
        return ValueTask.CompletedTask;
    }
}
