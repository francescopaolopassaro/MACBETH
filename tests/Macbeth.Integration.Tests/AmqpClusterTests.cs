using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using Macbeth.Protocol.Amqp;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Macbeth.Integration.Tests;

/// <summary>AMQP on three nodes of each server: any node can be connected to, and nothing is lost when the leader stops. Rust needs cargo build.</summary>
public sealed class AmqpClusterTests : IAsyncLifetime
{
    private const string Token = "amqp-cluster-token-0123456789";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-amqp-cluster-").FullName;
    private readonly Func<Task>?[] _stop = new Func<Task>?[3];
    private readonly List<IConnection> _connections = [];
    private readonly ClusterNode?[] _nodes = new ClusterNode?[3];

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var connection in _connections)
        {
            try
            {
                await connection.DisposeAsync();
            }
            catch (Exception)
            {
                // its node is gone
            }
        }

        for (var i = 0; i < 3; i++)
        {
            if (_stop[i] is { } stop) await stop();
        }

        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    private static string RustExe => Path.Combine(Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust")), "target", "debug", "macbeth-server.exe");

    private bool StartNet(int i, int raft, int amqp)
    {
        var broker = new MacbethBroker(Path.Combine(_root, "n" + i), new BrokerOptions { Replicated = true });
        var others = Enumerable.Range(0, 3).Where(o => o != i).ToList();
        var node = ClusterNode.Start(broker, new ClusterOptions
        {
            ElectionTimeout = TimeSpan.FromSeconds(3),
            NodeId = "n" + i,
            Listen = "127.0.0.1:" + (raft + i),
            Peers = others.ToDictionary(o => "n" + o, o => "127.0.0.1:" + (raft + o)),
            Token = Token,
            SnapshotEntries = 20,
        });
        var server = new AmqpServer(broker, new AmqpServerOptions { Port = amqp + i, Peers = others.ToDictionary(o => "n" + o, o => "127.0.0.1:" + (amqp + o)) });
        server.Start();
        _nodes[i] = node;
        _stop[i] = async () =>
        {
            _stop[i] = null;
            await server.DisposeAsync();
            node.Dispose();
            broker.Dispose();
        };
        return true;
    }

    private bool StartRust(int i, int raft, int amqp)
    {
        var others = Enumerable.Range(0, 3).Where(o => o != i).ToList();
        var peers = string.Join(' ', others.Select(o => $"--cluster-peer n{o}=127.0.0.1:{raft + o} --amqp-peer n{o}=127.0.0.1:{amqp + o}"));
        var start = new ProcessStartInfo(RustExe,
            $"--data \"{Path.Combine(_root, "r" + i)}\" --port {amqp + 100 + i} --mqtt-port 0 --amqp-port {amqp + i} --cluster-id n{i} --cluster-listen 127.0.0.1:{raft + i} --cluster-snapshot-entries 20 --cluster-election-ms 3000 {peers}")
        { UseShellExecute = false, CreateNoWindow = true };
        start.Environment["MACBETH_CLUSTER_TOKEN"] = Token;
        var process = Process.Start(start)!;
        _stop[i] = () =>
        {
            _stop[i] = null;
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
            process.Dispose();
            return Task.CompletedTask;
        };
        return true;
    }

    /// <summary>Connects, trying again while the cluster has no leader.</summary>
    private async Task<(IConnection, IChannel)> ConnectAsync(int port)
    {
        var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = port, AutomaticRecoveryEnabled = false, RequestedConnectionTimeout = TimeSpan.FromSeconds(5) };
        for (var clock = Stopwatch.StartNew(); ;)
        {
            try
            {
                var connection = await factory.CreateConnectionAsync();
                _connections.Add(connection);
                return (connection, await connection.CreateChannelAsync(new CreateChannelOptions(true, true)));
            }
            catch (Exception) when (clock.Elapsed < TimeSpan.FromSeconds(30))
            {
                await Task.Delay(200);
            }
        }
    }

    private static async Task<List<string>> ConsumeAsync(IChannel channel, string queue, int count, bool ack)
    {
        var got = new ConcurrentQueue<string>();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, message) =>
        {
            got.Enqueue(Encoding.UTF8.GetString(message.Body.Span));
            if (ack) await channel.BasicAckAsync(message.DeliveryTag, false);
        };
        var tag = await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
        for (var clock = Stopwatch.StartNew(); got.Count < count; await Task.Delay(20))
        {
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), $"{queue}: got {got.Count} of {count}: {string.Join(',', got)}");
        }

        if (ack) await channel.BasicCancelAsync(tag);
        return [.. got.Order()];
    }

    private static async Task EmptyAsync(IChannel channel, string queue)
    {
        await Task.Delay(200);
        Assert.Null(await channel.BasicGetAsync(queue, autoAck: true));
    }

    [Theory]
    [InlineData("net", 19380, 19390)]
    [InlineData("rust", 19600, 19610)]
    public async Task A_node_that_stops_leading_closes_its_clients_so_that_they_connect_again(string kind, int raft, int amqp)
    {
        if (kind == "rust" && !File.Exists(RustExe)) return;
        for (var i = 0; i < 3; i++) _ = kind == "net" ? StartNet(i, raft, amqp) : StartRust(i, raft, amqp);
        var (_, first) = await ConnectAsync(amqp);
        await first.QueueDeclareAsync("jobs", durable: true, exclusive: false, autoDelete: false);
        var leader = await LeaderAsync(kind, raft, amqp);
        var (direct, _) = await ConnectAsync(amqp + leader);
        var closed = new TaskCompletionSource();
        direct.ConnectionShutdownAsync += (_, _) =>
        {
            closed.TrySetResult();
            return Task.CompletedTask;
        };

        // The node stays up, but it is not the leader any more.
        if (kind == "net")
        {
            _nodes[leader]!.RemoveNode("n" + leader);
        }
        else
        {
            using var line = new System.Net.Sockets.TcpClient("127.0.0.1", amqp + 100 + leader);
            using var reader = new StreamReader(line.GetStream());
            await line.GetStream().WriteAsync(Encoding.UTF8.GetBytes($"CLUSTER REMOVE n{leader}\n"));
            Assert.StartsWith("OK", await reader.ReadLineAsync());
        }

        Assert.True(await Task.WhenAny(closed.Task, Task.Delay(TimeSpan.FromSeconds(10))) == closed.Task, "the client of the old leader was not closed");
        var (_, again) = await ConnectAsync(amqp + (leader + 1) % 3);
        await again.BasicPublishAsync("", "jobs", "after"u8.ToArray());
        Assert.Equal(["after"], await ConsumeAsync(again, "jobs", 1, ack: true));
    }

    [Theory]
    [InlineData("net", 19340, 19350)]
    [InlineData("rust", 19360, 19370)]
    public async Task Any_node_serves_and_nothing_is_lost_when_the_leader_stops(string kind, int raft, int amqp)
    {
        if (kind == "rust" && !File.Exists(RustExe)) return;
        for (var i = 0; i < 3; i++) _ = kind == "net" ? StartNet(i, raft, amqp) : StartRust(i, raft, amqp);

        // Through every node in turn: at least two of them pass the connection on.
        var (_, channel) = await ConnectAsync(amqp);
        await channel.ExchangeDeclareAsync("events", "topic", durable: true);
        var dead = new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "failures" };
        await channel.ExchangeDeclareAsync("failures", "fanout", durable: true);
        await channel.QueueDeclareAsync("jobs", durable: true, exclusive: false, autoDelete: false, dead);
        await channel.QueueDeclareAsync("failed", durable: true, exclusive: false, autoDelete: false);
        await channel.QueueDeclareAsync("scratch", durable: true, exclusive: false, autoDelete: false);
        await channel.QueueBindAsync("jobs", "events", "job.*");
        await channel.QueueBindAsync("failed", "failures", "");

        for (var i = 0; i < 3; i++)
        {
            var (_, other) = await ConnectAsync(amqp + i);
            for (var m = 0; m < 10; m++) await other.BasicPublishAsync("events", "job.new", Encoding.UTF8.GetBytes($"m{i}{m}"));
        }

        Assert.Equal(30u, (await channel.QueueDeclarePassiveAsync("jobs")).MessageCount);
        var bad = (await channel.BasicGetAsync("jobs", autoAck: false))!;
        await channel.BasicRejectAsync(bad.DeliveryTag, requeue: false);
        await channel.BasicPublishAsync("", "scratch", "x"u8.ToArray());
        Assert.Equal(1u, await channel.QueuePurgeAsync("scratch"));
        await channel.QueueDeleteAsync("scratch");
        // A large message is replicated; one past the limit is refused, and only its channel is closed.
        await channel.QueueDeclareAsync("large", durable: true, exclusive: false, autoDelete: false);
        var big = new byte[1000 * 1024];
        Random.Shared.NextBytes(big);
        await channel.BasicPublishAsync("", "large", big);
        Assert.Equal(big, (await channel.BasicGetAsync("large", autoAck: true))!.Body.ToArray());
        var (_, refused) = await ConnectAsync(amqp);
        await Assert.ThrowsAnyAsync<Exception>(async () => await refused.BasicPublishAsync("", "large", new byte[1100 * 1024]));
        // Held by this consumer, not acknowledged.
        var (_, holder) = await ConnectAsync(amqp + 1);
        await ConsumeAsync(holder, "jobs", 29, ack: false);

        // Stop the node that serves.
        var leader = await LeaderAsync(kind, raft, amqp);
        await _stop[leader]!();
        var survivor = amqp + (leader + 1) % 3;

        var (_, after) = await ConnectAsync(survivor);
        var all = await ConsumeAsync(after, "jobs", 29, ack: true);
        Assert.Equal(29, all.Distinct().Count());
        await EmptyAsync(after, "jobs");
        Assert.Equal([Encoding.UTF8.GetString(bad.Body.Span)], await ConsumeAsync(after, "failed", 1, ack: true));
        await EmptyAsync(after, "failed");
        await after.BasicPublishAsync("events", "job.more", "after"u8.ToArray());
        Assert.Equal(["after"], await ConsumeAsync(after, "jobs", 1, ack: true));
        var channelForScratch = await _connections[^1].CreateChannelAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => channelForScratch.QueueDeclarePassiveAsync("scratch"));
    }

    /// <summary>The node that leads, from the servers' own status.</summary>
    private async Task<int> LeaderAsync(string kind, int raft, int amqp)
    {
        // There is none while an election runs.
        for (var clock = Stopwatch.StartNew(); clock.Elapsed < TimeSpan.FromSeconds(30); await Task.Delay(100))
        {
            for (var i = 0; i < 3; i++)
            {
                if (kind == "net")
                {
                    if (_nodes[i] is { Role: RaftRole.Leader }) return i;
                    continue;
                }

                try
                {
                    using var client = new System.Net.Sockets.TcpClient();
                    await client.ConnectAsync("127.0.0.1", amqp + 100 + i);
                    using var reader = new StreamReader(client.GetStream());
                    await client.GetStream().WriteAsync("CLUSTER\n"u8.ToArray());
                    if ((await reader.ReadLineAsync())!.Contains(" leader ", StringComparison.OrdinalIgnoreCase)) return i;
                }
                catch (System.Net.Sockets.SocketException)
                {
                    // that node is stopped
                }
            }
        }

        throw new InvalidOperationException("no leader");
    }
}
