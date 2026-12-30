using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Core;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;

namespace Macbeth.Protocol.Amqp;

public sealed record AmqpServerOptions
{
    public string IpAddress { get; init; } = "127.0.0.1";

    /// <summary>0 picks a free port.</summary>
    public int Port { get; init; } = 5672;

    /// <summary>User name to PBKDF2 hash (<see cref="PasswordHasher"/>). Empty accepts any name, on this machine.</summary>
    public IReadOnlyDictionary<string, string> Users { get; init; } = new Dictionary<string, string>();

    public X509Certificate2? Certificate { get; init; }

    /// <summary>Accept clients from the network without users.</summary>
    public bool AllowAnonymous { get; init; }

    /// <summary>
    /// In a cluster: where the other nodes serve AMQP, node id to <c>host:port</c>. A node that is not the leader
    /// passes its connections on to the leader, so a client can connect to any node.
    /// </summary>
    public IReadOnlyDictionary<string, string> Peers { get; init; } = new Dictionary<string, string>();

    public int MaxConnections { get; init; } = 1024;

    public int MaxMessageBytes { get; init; } = 8 * 1024 * 1024;
}

/// <summary>What AMQP knows about a queue beyond what the broker does with it. Kept with the queue (<see cref="QueueOptions.ClientData"/>).</summary>
internal sealed record QueueSettings(string Arguments, string? DeadLetterExchange, string? DeadLetterKey, long? RejectAbove, bool Temporary = false)
{
    private static string Pack(string? text) => text is null ? "-" : "=" + Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string? Unpack(string field) => field == "-" ? null : Encoding.UTF8.GetString(Convert.FromBase64String(field[1..]));

    public override string ToString() =>
        $"amqp {Pack(Arguments)} {Pack(DeadLetterExchange)} {Pack(DeadLetterKey)} {RejectAbove?.ToString(CultureInfo.InvariantCulture) ?? "-"} {(Temporary ? 1 : 0)}";

    public static QueueSettings? Parse(string? data) => data?.Split(' ') is ["amqp", var args, var exchange, var key, var reject, var temporary]
        ? new QueueSettings(Unpack(args) ?? string.Empty, Unpack(exchange), Unpack(key),
            long.TryParse(reject, NumberStyles.None, CultureInfo.InvariantCulture, out var max) ? max : null, temporary == "1")
        : null;
}

/// <summary>
/// AMQP 0-9-1 over the queues and exchanges of a <see cref="MacbethBroker"/>, for the clients of RabbitMQ.
/// One virtual host. In a cluster the leader serves and the other nodes pass connections on to it. Messages of an AMQP publish are copied into each queue they reach.
/// </summary>
public sealed class AmqpServer : IAsyncDisposable
{
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentDictionary<TcpClient, Task> _connections = new();
    private Task? _accepting;
    private Task? _forwarding;

    internal MacbethBroker Broker { get; }

    internal AmqpServerOptions Options { get; }

    /// <summary>In a cluster a message is an entry of the replicated log: at most 1 MiB.</summary>
    internal int MaxMessageBytes => _cluster is null ? Options.MaxMessageBytes : Math.Min(Options.MaxMessageBytes, 1024 * 1024);

    /// <summary>Null for a queue that was not declared over AMQP.</summary>
    internal QueueSettings? Settings(string queue) => QueueSettings.Parse(Broker.GetQueue(queue)?.Options.ClientData);

    private readonly ClusterNode? _cluster;
    private volatile CancellationTokenSource? _session; // not null while this node serves AMQP itself

    /// <summary>Exclusive queues and the connection that owns each.</summary>
    internal ConcurrentDictionary<string, object> Owners { get; } = new(StringComparer.Ordinal);

    internal ConcurrentDictionary<string, int> Consumers { get; } = new(StringComparer.Ordinal);

    public AmqpServer(MacbethBroker broker, AmqpServerOptions? options = null)
    {
        Broker = broker ?? throw new ArgumentNullException(nameof(broker));
        Options = options ?? new AmqpServerOptions();
        _cluster = broker.Cluster;
        var address = IPAddress.Parse(Options.IpAddress);
        if (!IPAddress.IsLoopback(address) && Options.Users.Count == 0 && !Options.AllowAnonymous)
        {
            throw new ArgumentException("Refusing to listen on the network without users.");
        }

        _listener = new TcpListener(address, Options.Port);
        // A cluster node does it when it becomes the leader.
        if (_cluster is null) BeginServing();
    }

    /// <summary>Declares what is built in and takes over the queues from whoever served them before.</summary>
    private void BeginServing()
    {
        foreach (var (name, type) in new[] { ("amq.direct", ExchangeType.Direct), ("amq.fanout", ExchangeType.Fanout), ("amq.topic", ExchangeType.Words), ("amq.headers", ExchangeType.Headers) })
        {
            Broker.DeclareExchange(name, type);
        }

        Owners.Clear();
        Consumers.Clear();
        foreach (var name in Broker.ListQueues())
        {
            if (Settings(name) is not { } settings) continue;
            // Exclusive and auto-delete queues do not outlive the connections; unacknowledged messages go back.
            if (settings.Temporary) Broker.DeleteQueue(name);
            else Broker.GetQueue(name)?.ReleaseHeld();
        }

        _session = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
    }

    private void Supervise()
    {
        if (_cluster is null) return;
        var leader = _cluster.Role == RaftRole.Leader;
        if (leader && _session is null)
        {
            try
            {
                BeginServing();
            }
            catch (Exception ex) when (ex is NotLeaderException or TimeoutException)
            {
                // the leadership moved again: tried at the next turn
            }
        }
        else if (!leader && _session is { } old)
        {
            // Another node serves now: the clients here connect again.
            _session = null;
            old.Cancel();
        }
    }

    public int LocalPort => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Start()
    {
        _listener.Start();
        _accepting = Task.Run(AcceptAsync);
        _forwarding = Task.Run(MaintainAsync);
    }

    private async Task AcceptAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
            {
                return;
            }

            if (_connections.Count >= Options.MaxConnections)
            {
                client.Dispose();
                continue;
            }

            client.NoDelay = true;
            _connections[client] = Task.CompletedTask;
            _connections[client] = Task.Run(() => ServeAsync(client));
        }
    }

    /// <summary>A node that is not the leader copies the bytes both ways: the leader does TLS and the login.</summary>
    private async Task PassOnAsync(TcpClient client)
    {
        if (_cluster?.Leader is not { } leader || leader == _cluster.NodeId || !Options.Peers.TryGetValue(leader, out var address)) return;
        var colon = address.LastIndexOf(':');
        using var peer = new TcpClient { NoDelay = true };
        await peer.ConnectAsync(address[..colon].Trim('[', ']'), int.Parse(address[(colon + 1)..], CultureInfo.InvariantCulture), _stop.Token).ConfigureAwait(false);
        using var both = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        var out_ = client.GetStream().CopyToAsync(peer.GetStream(), both.Token);
        var back = peer.GetStream().CopyToAsync(client.GetStream(), both.Token);
        await Task.WhenAny(out_, back).ConfigureAwait(false);
        await both.CancelAsync().ConfigureAwait(false);
        try
        {
            await Task.WhenAll(out_, back).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException)
        {
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        try
        {
            if (_session is not { } session)
            {
                await PassOnAsync(client).ConfigureAwait(false);
                return;
            }

            var ends = session.Token;
            Stream stream = client.GetStream();
            if (Options.Certificate is { } certificate)
            {
                using var handshake = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                handshake.CancelAfter(TimeSpan.FromSeconds(10));
                var secure = new SslStream(stream, false);
                await secure.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate }, handshake.Token).ConfigureAwait(false);
                stream = secure;
            }

            await new AmqpConnection(this, stream).RunAsync(ends).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or AmqpException
            or System.Security.Authentication.AuthenticationException or OperationCanceledException or NotLeaderException or TimeoutException)
        {
            // the client is gone or does not speak the protocol
        }
        finally
        {
            _connections.TryRemove(client, out _);
            client.Dispose();
        }
    }

    // ---- publishing ----

    /// <summary>The queues a publish reaches. The default exchange reaches the queue named by the routing key.</summary>
    internal IReadOnlyList<string> Route(string exchange, string routingKey, Dictionary<string, object?>? headers)
    {
        if (exchange.Length == 0) return Broker.GetQueue(routingKey) is null ? [] : [routingKey];
        var type = Broker.Exchanges.TypeOf(exchange) ?? throw AmqpException.NotFound($"no exchange '{exchange}'");
        if (type != ExchangeType.Headers) return Broker.RouteExchange(exchange, routingKey);
        var present = string.Join(',', (headers ?? []).Select(h => Header(h.Key, h.Value)).OfType<string>());
        return Broker.RouteExchange(exchange, present);
    }

    internal static string? Header(string name, object? value)
    {
        var text = value switch
        {
            string s => s,
            bool b => b ? "true" : "false",
            long n => n.ToString(CultureInfo.InvariantCulture),
            _ => null,
        };
        bool Plain(string s) => !s.Any(c => c is ',' or '=' || char.IsWhiteSpace(c) || char.IsControl(c));
        return text is not null && Plain(name) && Plain(text) ? name + "=" + text : null;
    }

    /// <summary>Copies a message into each queue. False when a full queue refused it (<c>reject-publish</c>).</summary>
    internal bool Deliver(IReadOnlyList<string> queues, Content content, int priority, long timestampMs)
    {
        var taken = true;
        foreach (var name in queues)
        {
            if (Broker.GetQueue(name) is not { } queue) continue;
            if (Settings(name)?.RejectAbove is { } max)
            {
                queue.CatchUp();
                if (queue.Stats().Ready >= max)
                {
                    taken = false;
                    continue;
                }
            }

            // The topic is the queue itself: any routing key is allowed, also one that no topic name could hold.
            queue.EnqueueWithPriority(new MessageEnvelope(name, content.Encode(name), timestampMs), priority);
        }

        return taken;
    }

    /// <summary>Follows the leadership, and sends the dead letters of the queues that have a dead-letter exchange through it.</summary>
    private async Task MaintainAsync()
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(50));
        try
        {
            while (await timer.WaitForNextTickAsync(_stop.Token).ConfigureAwait(false))
            {
                Supervise();
                if (_session is null) continue;
                foreach (var name in Broker.ListQueues())
                {
                    if (Settings(name) is not { DeadLetterExchange: { } exchange } settings || Broker.GetQueue(name) is not { } queue) continue;
                    try
                    {
                        queue.ExpireDue();
                        var dead = Broker.PeekDeadLetters(name);
                        foreach (var (_, envelope, priority) in dead)
                        {
                            var content = Content.Decode(envelope.Topic, envelope.Payload) with { Exchange = exchange };
                            if (settings.DeadLetterKey is { } key) content = content with { RoutingKey = key };
                            else if (content.RoutingKey.Length == 0) content = content with { RoutingKey = name };
                            IReadOnlyList<string> queues;
                            try
                            {
                                queues = Route(exchange, content.RoutingKey, Properties.Read(content.Properties).Headers);
                            }
                            catch (AmqpException)
                            {
                                queues = []; // the exchange is gone: as in RabbitMQ, the message is dropped
                            }

                            // The TTL of the next queue counts from now.
                            Deliver(queues, content, priority, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                        }

                        if (dead.Count > 0) Broker.DropDeadLetters(name, dead[^1].Offset);
                    }
                    catch (Exception ex) when (ex is KeyNotFoundException or ObjectDisposedException or IOException or NotLeaderException or TimeoutException)
                    {
                        // a queue went away, or the leadership moved: what was not dropped is sent again
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    internal bool DeleteQueue(string name)
    {
        var existed = Broker.DeleteQueue(name);
        Owners.TryRemove(name, out _);
        Consumers.TryRemove(name, out _);
        return existed;
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        if (_accepting is not null) await _accepting.ConfigureAwait(false);
        if (_forwarding is not null) await _forwarding.ConfigureAwait(false);
        // Each connection gives back what it had not acknowledged before it ends.
        await Task.WhenAll(_connections.Values).ConfigureAwait(false);
        _stop.Dispose();
    }
}
