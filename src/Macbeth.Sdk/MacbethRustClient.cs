using System.Net.Sockets;
using System.Text;

namespace Macbeth.Sdk;

/// <summary>A message leased from a Rust server queue.</summary>
public sealed record RustLease(string Token, long Offset, int Attempt, string Topic, byte[] Payload);

/// <summary>Queue counts reported by the Rust server.</summary>
public sealed record RustQueueStats(int Ready, int Delayed, int Leased, int Dead);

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

    /// <summary>Creates an in-memory work queue on the Rust server. Returns false when it already exists.</summary>
    public async Task<bool> CreateQueueAsync(string queue, int maxDeliveries = 5, long leaseMs = 30000, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QCREATE {queue} {maxDeliveries} {leaseMs}", ct);
        return reply switch
        {
            "OK created" => true,
            "OK exists" => false,
            _ => throw new InvalidOperationException($"CreateQueue failed: {reply}"),
        };
    }

    /// <summary>Adds a message to a queue. Returns the queue's own offset for the message.</summary>
    public async Task<long> QueueEnqueueAsync(string queue, string topic, byte[] payload, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QPUB {queue} {topic} {Convert.ToBase64String(payload)}", ct);
        if (reply.StartsWith("OK ", StringComparison.Ordinal) && long.TryParse(reply.AsSpan(3), out var offset)) return offset;
        throw new InvalidOperationException($"Enqueue failed: {reply}");
    }

    /// <summary>Leases up to <paramref name="max"/> messages. Acknowledge each with <see cref="QueueAckAsync"/>.</summary>
    public async Task<IReadOnlyList<RustLease>> QueueDequeueAsync(string queue, int max = 1, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync($"QDEQ {queue} {max}");
            var leases = new List<RustLease>();
            while (true)
            {
                var line = await _reader.ReadLineAsync(ct) ?? throw new IOException("Connection closed by the server.");
                if (line == "END") return leases;
                if (line.StartsWith("ERR", StringComparison.Ordinal)) throw new InvalidOperationException(line);
                var parts = line.Split(' ', 6);
                if (parts.Length != 6 || parts[0] != "L") throw new InvalidOperationException($"Malformed lease: {line}");
                leases.Add(new RustLease(parts[1], long.Parse(parts[2]), int.Parse(parts[3]), parts[4], Convert.FromBase64String(parts[5])));
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Confirms a lease. Returns false when the lease is unknown or expired.</summary>
    public async Task<bool> QueueAckAsync(string queue, string token, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QACK {queue} {token}", ct);
        return reply == "OK 1" ? true : reply == "OK 0" ? false : throw new InvalidOperationException($"Ack failed: {reply}");
    }

    /// <summary>Gives a lease back after <paramref name="delayMs"/> milliseconds, or dead-letters it when out of attempts.</summary>
    public async Task<bool> QueueNackAsync(string queue, string token, long delayMs = 0, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QNACK {queue} {token} {delayMs}", ct);
        return reply == "OK 1" ? true : reply == "OK 0" ? false : throw new InvalidOperationException($"Nack failed: {reply}");
    }

    /// <summary>Counts of ready, delayed, leased and dead-lettered messages.</summary>
    public async Task<RustQueueStats> QueueStatsAsync(string queue, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QSTATS {queue}", ct);
        if (!reply.StartsWith("STATS ", StringComparison.Ordinal)) throw new InvalidOperationException(reply);
        var values = reply[6..].Split(' ').Select(kv => kv.Split('=')).ToDictionary(kv => kv[0], kv => int.Parse(kv[1]));
        return new RustQueueStats(values["ready"], values["delayed"], values["leased"], values["dead"]);
    }

    /// <summary>Moves up to <paramref name="max"/> dead letters back to ready. Returns how many were moved.</summary>
    public async Task<int> QueueReplayAsync(string queue, int max = 1000, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QREPLAY {queue} {max}", ct);
        if (reply.StartsWith("OK ", StringComparison.Ordinal) && int.TryParse(reply.AsSpan(3), out var n)) return n;
        throw new InvalidOperationException($"Replay failed: {reply}");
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
