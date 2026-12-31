using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Net.Sockets;
using System.Text;

namespace Macbeth.Sdk;

/// <summary>A message leased from a Rust server queue.</summary>
public sealed record RustLease(string Token, long Offset, int Attempt, string Topic, byte[] Payload);

/// <summary>Queue counts reported by the Rust server.</summary>
public sealed record RustQueueStats(int Ready, int Delayed, int Leased, int Dead);

/// <summary>A record read from the Rust server's log.</summary>
/// <summary>Security settings of a connection to the Rust server.</summary>
/// <param name="Token">Sent with AUTH when the server runs with <c>--token-file</c> or <c>MACBETH_TOKEN</c>.</param>
/// <param name="UseTls">True when the server runs with <c>--tls-cert</c>.</param>
/// <param name="ServerCertificateValidation">Custom server certificate check; null uses the system trust store.</param>
/// <param name="ClientCertificate">Client certificate, for a server run with <c>--client-ca</c>.</param>
public sealed record RustConnectionOptions(
    string? Token = null,
    bool UseTls = false,
    RemoteCertificateValidationCallback? ServerCertificateValidation = null,
    X509Certificate2? ClientCertificate = null)
{
    /// <summary>A user of the line protocol, sent with LOGIN in place of the token: it may do what the ACL allows.</summary>
    public string? User { get; init; }

    public string? Password { get; init; }
}

public sealed record RustPartitionPublished(int Partition, long Offset, bool Duplicate);

public sealed record RustGroupAssignment(long Generation, IReadOnlyList<int> Partitions);

public sealed record RustPartitionRecord(int Partition, long Offset, long TimestampMs, string? Key, byte[] Payload);

public sealed record RustRecord(long Offset, long TimestampMs, string Topic, byte[] Payload);

/// <summary>Result of a bulk publish: stored and rejected counts, and the first and last offset stored (-1 when none).</summary>
public sealed record RustBulkResult(long Stored, long Rejected, long FirstOffset, long LastOffset);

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

    private MacbethRustClient(TcpClient tcp, Stream stream)
    {
        _tcp = tcp;
        _reader = new StreamReader(stream, Encoding.UTF8, leaveOpen: true);
        _writer = new StreamWriter(stream, new UTF8Encoding(false)) { AutoFlush = true, NewLine = "\n" };
    }

    /// <summary>Connects to a Rust server, for example <c>ConnectAsync("127.0.0.1", 1884)</c>.</summary>
    public static async Task<MacbethRustClient> ConnectAsync(string host, int port, CancellationToken ct = default)
    {
        var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync(host, port, ct);
        return new MacbethRustClient(tcp, tcp.GetStream());
    }

    /// <summary>Connects with TLS and/or token authentication, as configured on the server.</summary>
    public static async Task<MacbethRustClient> ConnectAsync(string host, int port, RustConnectionOptions options, CancellationToken ct = default)
    {
        var tcp = new TcpClient { NoDelay = true };
        try
        {
            await tcp.ConnectAsync(host, port, ct);
            Stream stream = tcp.GetStream();
            if (options.UseTls)
            {
                var tls = new SslStream(stream, leaveInnerStreamOpen: false);
                await tls.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
                {
                    TargetHost = host,
                    ClientCertificates = options.ClientCertificate is null ? null : new X509CertificateCollection { options.ClientCertificate },
                    RemoteCertificateValidationCallback = options.ServerCertificateValidation,
                }, ct);
                stream = tls;
            }

            var client = new MacbethRustClient(tcp, stream);
            if (options.User is not null)
            {
                if (options.User.Any(char.IsWhiteSpace) || options.Password is not { } password || password.AsSpan().ContainsAny('\r', '\n'))
                    throw new ArgumentException("A user name is one word and goes with a password of one line.", nameof(options));
                var reply = await client.SendAsync($"LOGIN {options.User} {password}", ct);
                if (reply != "OK") throw new UnauthorizedAccessException($"The server refused the user: {reply}");
            }
            else if (options.Token is not null)
            {
                var reply = await client.SendAsync($"AUTH {options.Token}", ct);
                if (reply != "OK") throw new UnauthorizedAccessException($"The server refused the token: {reply}");
            }

            return client;
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Takes a distributed lock, or renews it when <paramref name="owner"/> has it. Returns the fencing token, or null
    /// when another has it after <paramref name="wait"/> (at most one minute, during which this connection is busy).
    /// Names have no spaces.
    /// </summary>
    public async Task<long?> TryLockAsync(string tenant, string name, string owner, TimeSpan ttl, TimeSpan wait = default, CancellationToken ct = default)
    {
        var reply = await SendAsync($"LOCK {Word(tenant)} {Word(name)} {Word(owner)} {(long)ttl.TotalMilliseconds} {(long)wait.TotalMilliseconds}", ct);
        if (reply == "BUSY") return null;
        return reply.StartsWith("OK ", StringComparison.Ordinal) ? long.Parse(reply.AsSpan(3)) : throw new InvalidOperationException($"Lock refused: {reply}");
    }

    /// <summary>False when <paramref name="owner"/> does not hold the lock.</summary>
    public async Task<bool> UnlockAsync(string tenant, string name, string owner, CancellationToken ct = default)
    {
        var reply = await SendAsync($"UNLOCK {Word(tenant)} {Word(name)} {Word(owner)}", ct);
        return reply == "OK" || (reply == "ERR not held" ? false : throw new InvalidOperationException($"Unlock refused: {reply}"));
    }

    /// <summary>
    /// A lock that is renewed until it is disposed. Null when another has it after <paramref name="wait"/>.
    /// Watch <see cref="MacbethLock.Lost"/>, and hand <see cref="MacbethLock.Token"/> to what the lock protects.
    /// </summary>
    public async Task<MacbethLock?> AcquireLockAsync(string tenant, string name, TimeSpan ttl, TimeSpan wait = default, CancellationToken ct = default)
    {
        var owner = Guid.NewGuid().ToString("N");
        return await TryLockAsync(tenant, name, owner, ttl, wait, ct) is { } token ? new MacbethLock(this, tenant, name, owner, ttl, token) : null;
    }

    private static string Word(string text) =>
        string.IsNullOrEmpty(text) || text.Any(char.IsWhiteSpace) ? throw new ArgumentException("A lock name, tenant or owner is one word.") : text;

    /// <summary>Creates a partitioned topic, or checks that it exists with the same partition count.</summary>
    /// <summary>Adds partitions, up to <paramref name="partitions"/> in all. Group members must join again.</summary>
    public async Task AddPartitionsAsync(string topic, int partitions, CancellationToken ct = default) =>
        await OkAsync($"PGROW {topic} {partitions}", ct);

    public async Task CreatePartitionedTopicAsync(string topic, int partitions, CancellationToken ct = default) =>
        await OkAsync($"PCREATE {topic} {partitions}", ct);

    /// <summary>Publishes to a partitioned topic. With a producer id and sequence, a retry is not stored twice.</summary>
    public async Task<RustPartitionPublished> PublishPartitionedAsync(string topic, byte[] payload, string? key = null, string? producerId = null, long sequence = 0, CancellationToken ct = default)
    {
        var encodedKey = key is null ? "-" : Convert.ToBase64String(Encoding.UTF8.GetBytes(key));
        var suffix = producerId is null ? string.Empty : $" {producerId} {sequence}";
        var reply = await SendAsync($"PPUB {topic} {encodedKey} {Convert.ToBase64String(payload)}{suffix}", ct);
        return reply.Split(' ') is [var status and ("OK" or "DUP"), var partition, var offset]
            ? new RustPartitionPublished(int.Parse(partition), long.Parse(offset), status == "DUP")
            : throw new InvalidOperationException($"Publish refused: {reply}");
    }

    /// <summary>Joins a consumer group (or refreshes the membership) and returns the assigned partitions.</summary>
    public async Task<RustGroupAssignment> JoinGroupAsync(string topic, string group, string member, TimeSpan? sessionTimeout = null, CancellationToken ct = default) =>
        ParseAssignment(await OkAsync($"PJOIN {topic} {group} {member} {(long)(sessionTimeout ?? TimeSpan.FromSeconds(30)).TotalMilliseconds}", ct));

    /// <summary>Keeps the member alive. A changed generation means a rebalance happened.</summary>
    public async Task<RustGroupAssignment> HeartbeatAsync(string topic, string group, string member, CancellationToken ct = default) =>
        ParseAssignment(await OkAsync($"PBEAT {topic} {group} {member}", ct));

    public async Task LeaveGroupAsync(string topic, string group, string member, CancellationToken ct = default) =>
        await OkAsync($"PLEAVE {topic} {group} {member}", ct);

    /// <summary>Records of the member's partitions from the committed offsets.</summary>
    public Task<IReadOnlyList<RustPartitionRecord>> PollGroupAsync(string topic, string group, string member, long generation, int max, CancellationToken ct = default) =>
        PollGroupAsync(topic, group, member, generation, max, TimeSpan.Zero, ct);

    /// <summary>Waits up to <paramref name="wait"/> (at most 30 s) for something to read: long polling.</summary>
    public async Task<IReadOnlyList<RustPartitionRecord>> PollGroupAsync(string topic, string group, string member, long generation, int max, TimeSpan wait, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync($"PPOLL {topic} {group} {member} {generation} {max} {(long)wait.TotalMilliseconds}".AsMemory(), ct);
            var records = new List<RustPartitionRecord>();
            while (true)
            {
                var line = await _reader.ReadLineAsync(ct) ?? throw new IOException("The server closed the connection.");
                if (line == "END") return records;
                if (line.Split(' ') is not ["R", var partition, var offset, var timestamp, var key, var payload])
                {
                    throw new InvalidOperationException($"Poll refused: {line}");
                }

                records.Add(new RustPartitionRecord(
                    int.Parse(partition), long.Parse(offset), long.Parse(timestamp),
                    key == "-" ? null : Encoding.UTF8.GetString(Convert.FromBase64String(key)),
                    Convert.FromBase64String(payload)));
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task CommitPartitionAsync(string topic, string group, string member, long generation, int partition, long nextOffset, CancellationToken ct = default) =>
        await OkAsync($"PCOMMIT {topic} {group} {member} {generation} {partition} {nextOffset}", ct);

    /// <summary>Declares a <c>direct</c>, <c>topic</c> or <c>fanout</c> exchange.</summary>
    public async Task DeclareExchangeAsync(string exchange, string type, CancellationToken ct = default) =>
        await OkAsync($"XDECLARE {exchange} {type}", ct);

    public async Task BindAsync(string exchange, string queue, string pattern, CancellationToken ct = default) =>
        await OkAsync($"XBIND {exchange} {queue} {pattern}", ct);

    public async Task<bool> UnbindAsync(string exchange, string queue, string pattern, CancellationToken ct = default) =>
        await OkAsync($"XUNBIND {exchange} {queue} {pattern}", ct) == "1";

    /// <summary>Publishes to an exchange and returns how many queues got the message.</summary>
    public async Task<int> PublishToExchangeAsync(string exchange, string routingKey, byte[] payload, CancellationToken ct = default) =>
        int.Parse(await OkAsync($"XPUB {exchange} {routingKey} {Convert.ToBase64String(payload)}", ct));

    /// <summary>
    /// Applies messages and group offsets together or not at all. With a producer id and sequence, a retry is not
    /// applied twice.
    /// </summary>
    public async Task<RustTransactionResult> CommitTransactionAsync(RustTransaction transaction, string? producerId = null, long sequence = 0, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        await _gate.WaitAsync(ct);
        try
        {
            async Task<string> ExchangeAsync(string line)
            {
                await _writer.WriteLineAsync(line.AsMemory(), ct);
                return await _reader.ReadLineAsync(ct) ?? throw new IOException("The server closed the connection.");
            }

            var reply = await ExchangeAsync("TBEGIN");
            foreach (var line in transaction.Lines)
            {
                if (!reply.StartsWith("OK", StringComparison.Ordinal)) break;
                reply = await ExchangeAsync(line);
            }

            if (!reply.StartsWith("OK", StringComparison.Ordinal))
            {
                await ExchangeAsync("TABORT");
                throw new InvalidOperationException($"The server refused the transaction: {reply}");
            }

            reply = await ExchangeAsync(producerId is null ? "TCOMMIT" : $"TCOMMIT {producerId} {sequence}");
            if (reply == "DUP")
            {
                return new RustTransactionResult(true, [], []);
            }

            if (reply.Split(' ') is not ["OK", var offsets, var partitioned])
            {
                throw new InvalidOperationException($"The server refused the transaction: {reply}");
            }

            return new RustTransactionResult(
                false,
                offsets == "-" ? [] : offsets.Split(',').Select(long.Parse).ToArray(),
                partitioned == "-" ? [] : partitioned.Split(',').Select(p => p.Split(':')).Select(p => (int.Parse(p[0]), long.Parse(p[1]))).ToArray());
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Sends a command whose success reply starts with OK and returns the rest.</summary>
    private async Task<string> OkAsync(string command, CancellationToken ct)
    {
        var reply = await SendAsync(command, ct);
        return reply.StartsWith("OK", StringComparison.Ordinal) ? reply[2..].Trim() : throw new InvalidOperationException($"The server refused the command: {reply}");
    }

    private static RustGroupAssignment ParseAssignment(string reply) =>
        reply.Split(' ') is [var generation, var list]
            ? new RustGroupAssignment(long.Parse(generation), list == "-" ? [] : list.Split(',').Select(int.Parse).ToArray())
            : throw new InvalidOperationException($"Unexpected assignment: {reply}");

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

    /// <summary>Reads up to <paramref name="max"/> records starting at the first record written at or after <paramref name="timestampMs"/> (READ AT).</summary>
    public Task<IReadOnlyList<RustRecord>> ReadAtAsync(long timestampMs, int max = 100, CancellationToken ct = default) =>
        ReadCommandAsync($"READ AT {timestampMs} {max}", ct);

    /// <summary>Reads up to <paramref name="max"/> records starting at <paramref name="from"/> (the server caps this at 10,000).</summary>
    public Task<IReadOnlyList<RustRecord>> ReadAsync(long from, int max = 100, CancellationToken ct = default) =>
        ReadCommandAsync($"READ {from} {max}", ct);

    private async Task<IReadOnlyList<RustRecord>> ReadCommandAsync(string command, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync(command);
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

    /// <summary>As <see cref="CreateQueueAsync(string, int, long, CancellationToken)"/>, with every option.</summary>
    public async Task<bool> CreateQueueAsync(string queue, RustQueueOptions options, CancellationToken ct = default)
    {
        var reply = await SendAsync(QueueCommand("QCREATE", queue, options), ct);
        return reply switch
        {
            "OK created" => true,
            "OK exists" => false,
            _ => throw new InvalidOperationException($"CreateQueue failed: {reply}"),
        };
    }

    /// <summary>Replaces the options of a queue; its messages stay. False when there is no such queue.</summary>
    public async Task<bool> SetQueueOptionsAsync(string queue, RustQueueOptions options, CancellationToken ct = default)
    {
        var reply = await SendAsync(QueueCommand("QSET", queue, options), ct);
        return reply == "OK" || (reply == "ERR no such queue" ? false : throw new InvalidOperationException($"SetQueueOptions failed: {reply}"));
    }

    private static string QueueCommand(string command, string queue, RustQueueOptions o)
    {
        var line = $"{command} {queue} {o.MaxDeliveries} {o.LeaseMs}";
        if (o.DeadLetterTopic is not null) line += $" {Word(o.DeadLetterTopic)}";
        if (o.TtlMs is { } ttl) line += $" ttl={ttl}";
        if (o.MaxLength is { } max) line += $" max={max}";
        return o.RejectWhenFull ? line + " overflow=reject" : line;
    }

    /// <summary>Adds a message to a queue. Returns the queue's own offset for the message.</summary>
    public async Task<long> QueueEnqueueAsync(string queue, string topic, byte[] payload, CancellationToken ct = default)
    {
        var reply = await SendAsync($"QPUB {queue} {topic} {Convert.ToBase64String(payload)}", ct);
        if (reply.StartsWith("OK ", StringComparison.Ordinal) && long.TryParse(reply.AsSpan(3), out var offset)) return offset;
        throw new InvalidOperationException($"Enqueue failed: {reply}");
    }

    /// <summary>Leases up to <paramref name="max"/> messages. Acknowledge each with <see cref="QueueAckAsync"/>.</summary>
    public Task<IReadOnlyList<RustLease>> QueueDequeueAsync(string queue, int max = 1, CancellationToken ct = default) =>
        QueueDequeueAsync(queue, max, TimeSpan.Zero, ct);

    /// <summary>Waits up to <paramref name="wait"/> (at most 30 s) for a message: long polling.</summary>
    public async Task<IReadOnlyList<RustLease>> QueueDequeueAsync(string queue, int max, TimeSpan wait, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync($"QDEQ {queue} {max} {(long)wait.TotalMilliseconds}");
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

    /// <summary>
    /// Publishes many payloads with one BULK command. <paramref name="progress"/> receives the number of lines the
    /// server has consumed every 1000 lines. The whole exchange holds the connection, so no other command interleaves.
    /// </summary>
    public async Task<RustBulkResult> BulkPublishAsync(string topic, IReadOnlyList<byte[]> payloads, IProgress<int>? progress = null, CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            await _writer.WriteLineAsync($"BULK {topic} {payloads.Count}");
            var ready = await _reader.ReadLineAsync(ct) ?? throw new IOException("Connection closed by the server.");
            if (ready != "READY")
            {
                throw new InvalidOperationException($"Bulk publish refused: {ready}");
            }
            foreach (var payload in payloads)
            {
                await _writer.WriteLineAsync(Convert.ToBase64String(payload));
            }
            await _writer.FlushAsync(ct);

            while (true)
            {
                var line = await _reader.ReadLineAsync(ct) ?? throw new IOException("Connection closed by the server.");
                if (line.StartsWith("PROGRESS ", StringComparison.Ordinal))
                {
                    if (int.TryParse(line.AsSpan(9), out var done)) progress?.Report(done);
                    continue;
                }
                if (line.StartsWith("OK ", StringComparison.Ordinal))
                {
                    var parts = line.Split(' ');
                    return new RustBulkResult(long.Parse(parts[1]), long.Parse(parts[2]), long.Parse(parts[3]), long.Parse(parts[4]));
                }
                throw new InvalidOperationException($"Bulk publish failed: {line}");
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

public sealed record RustTransactionResult(bool Duplicate, IReadOnlyList<long> Offsets, IReadOnlyList<(int Partition, long Offset)> Partitioned);

/// <summary>What a transaction does; send it with <see cref="MacbethRustClient.CommitTransactionAsync"/>.</summary>
public sealed class RustTransaction
{
    internal List<string> Lines { get; } = [];

    public RustTransaction Publish(string topic, byte[] payload) => Add($"TPUB {Word(topic)} {Convert.ToBase64String(payload)}");

    public RustTransaction PublishToTopic(string topic, byte[] payload, string? key = null) =>
        Add($"TPPUB {Word(topic)} {(key is null ? "-" : Convert.ToBase64String(Encoding.UTF8.GetBytes(key)))} {Convert.ToBase64String(payload)}");

    public RustTransaction CommitOffset(string topic, string group, string member, long generation, int partition, long nextOffset) =>
        Add($"TOFFSET {Word(topic)} {Word(group)} {Word(member)} {generation} {partition} {nextOffset}");

    private RustTransaction Add(string line)
    {
        Lines.Add(line);
        return this;
    }

    // A space or a newline in a name would change the command.
    private static string Word(string value) =>
        !string.IsNullOrEmpty(value) && !value.Any(c => char.IsWhiteSpace(c) || char.IsControl(c))
            ? value
            : throw new ArgumentException("Names must not be empty or contain spaces.", nameof(value));
}

/// <summary>The options of a queue, for either server. <c>RejectWhenFull</c> needs a <c>MaxLength</c>.</summary>
public sealed record RustQueueOptions(
    int MaxDeliveries = 5, long LeaseMs = 30000, int? MaxLength = null, bool RejectWhenFull = false, long? TtlMs = null, string? DeadLetterTopic = null);
