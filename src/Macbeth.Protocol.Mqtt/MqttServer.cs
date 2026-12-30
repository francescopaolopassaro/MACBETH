using System.Net.Security;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Channels;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Protocol.Mqtt;

public sealed record MqttServerOptions
{
    /// <summary>TCP port to listen on. Use 0 to let the operating system choose (see <see cref="MqttServer.LocalPort"/>).</summary>
    public int Port { get; init; } = 1883;

    public string IpAddress { get; init; } = "0.0.0.0";

    /// <summary>When set, CONNECT must provide exactly these credentials.</summary>
    public string? Username { get; init; }

    public string? Password { get; init; }

    /// <summary>Largest accepted control packet body (payload limit).</summary>
    public int MaxPacketBytes { get; init; } = 1024 * 1024;

    /// <summary>Largest number of open connections. A connection over the limit is closed at once.</summary>
    public int MaxConnections { get; init; } = 10_000;

    /// <summary>Largest number of subscriptions of one connection; further ones are refused with 0x80.</summary>
    public int MaxSubscriptionsPerSession { get; init; } = 1000;

    /// <summary>Largest number of QoS 2 publishes of one client waiting for PUBREL.</summary>
    public int MaxPendingQos2 { get; init; } = 100;

    /// <summary>Largest number of QoS 1/2 messages kept for one client; over it the oldest is dropped.</summary>
    public int MaxQueuedMessages { get; init; } = 1000;

    /// <summary>Largest number of kept sessions (clean session off).</summary>
    public int MaxPersistentSessions { get; init; } = 10_000;

    /// <summary>
    /// A kept session whose client stays away this long is forgotten with its queued messages. Null keeps it until the
    /// client comes back, as MQTT 3.1.1 says.
    /// </summary>
    public TimeSpan? SessionExpiry { get; init; }

    /// <summary>Where kept sessions are stored. Null uses the folder <c>mqtt-sessions</c> of the broker data.</summary>
    public string? SessionDirectory { get; init; }

    /// <summary>Largest number of outbound packets queued for one session before it is disconnected as a slow consumer.</summary>
    public int OutboundQueueCapacity { get; init; } = 1024;

    /// <summary>Optional topic ACL enforced on PUBLISH (silently dropped when denied) and SUBSCRIBE (0x80 when denied).</summary>
    public Macbeth.Core.Security.TopicAcl? Acl { get; init; }

    /// <summary>
    /// Users with PBKDF2 password hashes (see <see cref="Macbeth.Core.Security.PasswordHasher"/>).
    /// When non-empty, it takes precedence over <see cref="Username"/>/<see cref="Password"/>.
    /// </summary>
    public IReadOnlyDictionary<string, string> Users { get; init; } = new Dictionary<string, string>();

    /// <summary>Server certificate. When set, the listener speaks TLS (MQTT over TLS, usually port 8883).</summary>
    public System.Security.Cryptography.X509Certificates.X509Certificate2? Certificate { get; init; }

    /// <summary>With TLS enabled, require a client certificate (mutual TLS).</summary>
    public bool RequireClientCertificate { get; init; }
}

/// <summary>
/// MQTT 3.1.1 facade over <see cref="MacbethBroker"/>.
/// Inbound publishes are appended to the broker log (QoS 0, 1 and 2 with exactly-once into the log).
/// Subscriptions receive live pushes and retained messages at QoS 0, 1 or 2. With clean session off, subscriptions
/// and undelivered messages are kept across reconnects and restarts.
/// </summary>
public sealed class MqttServer : IAsyncDisposable
{
    private readonly MacbethBroker _broker;
    private readonly MqttServerOptions _options;
    private readonly ConcurrentDictionary<Guid, MqttSession> _sessions = new();
    // The current session of each client id: a second CONNECT with the same id takes over (MQTT 3.1.1, 3.1.4).
    private readonly ConcurrentDictionary<string, MqttSession> _clients = new(StringComparer.Ordinal);
    private readonly Dictionary<string, MqttSessionState> _kept = new(StringComparer.Ordinal);
    private readonly object _keptGate = new();
    private TcpListener? _listener;
    private CancellationTokenSource? _cts;
    private Task? _acceptLoop;
    private int _disposed;

    public MqttServer(MacbethBroker broker, MqttServerOptions? options = null)
    {
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _options = options ?? new MqttServerOptions();
    }

    /// <summary>The bound port. Valid after <see cref="StartAsync"/>.</summary>
    public int LocalPort => _listener is null
        ? throw new InvalidOperationException("The server is not started.")
        : ((IPEndPoint)_listener.LocalEndpoint).Port;

    public int ActiveSessions => _sessions.Count;

    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed == 1, this);
        if (_listener is not null)
        {
            throw new InvalidOperationException("The server is already started.");
        }

        _listener = new TcpListener(IPAddress.Parse(_options.IpAddress), _options.Port);
        _listener.Start();
        lock (_keptGate)
        {
            foreach (var state in MqttSessionState.LoadAll(SessionDirectory, _options.MaxQueuedMessages))
            {
                _kept[state.ClientId] = state;
            }
        }

        _broker.MessagePublished += OnMessagePublished;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _acceptLoop = Task.Run(() => AcceptLoopAsync(_cts.Token));
        if (_options.SessionExpiry is { } expiry)
        {
            _ = Task.Run(() => ExpireLoopAsync(expiry, _cts.Token));
        }

        return Task.CompletedTask;
    }

    public async Task StopAsync()
    {
        if (_listener is null)
        {
            return;
        }

        _broker.MessagePublished -= OnMessagePublished;
        _cts?.Cancel();
        _listener.Stop();

        foreach (var session in _sessions.Values)
        {
            session.Close();
        }

        if (_acceptLoop is not null)
        {
            try
            {
                await _acceptLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // expected on shutdown
            }
        }

        lock (_keptGate)
        {
            foreach (var state in _kept.Values)
            {
                state.Dispose();
            }

            _kept.Clear();
        }

        _listener = null;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await StopAsync().ConfigureAwait(false);
        _cts?.Dispose();
    }

    private bool Expired(MqttSessionState state) =>
        _options.SessionExpiry is { } expiry && state.OfflineSinceMs is { } since
        && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - since > (long)expiry.TotalMilliseconds;

    private async Task ExpireLoopAsync(TimeSpan expiry, CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(Math.Clamp(expiry.TotalMilliseconds / 4, 100, 60_000)));
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                lock (_keptGate)
                {
                    foreach (var (id, state) in _kept.Where(k => Expired(k.Value)).ToList())
                    {
                        state.Delete();
                        _kept.Remove(id);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // stopping
        }
    }

    private string SessionDirectory => _options.SessionDirectory ?? Path.Combine(_broker.DataDirectory, "mqtt-sessions");

    /// <summary>The delivery state for an accepted CONNECT, and whether a kept session was found.</summary>
    internal (MqttSessionState State, bool Present) OpenState(string clientId, string? user, bool cleanSession)
    {
        lock (_keptGate)
        {
            if (_kept.TryGetValue(clientId, out var kept))
            {
                if (!cleanSession && !Expired(kept) && string.Equals(kept.User, user, StringComparison.Ordinal))
                {
                    return (kept, true);
                }

                kept.Delete();
                _kept.Remove(clientId);
            }

            if (cleanSession || _kept.Count >= _options.MaxPersistentSessions)
            {
                return (MqttSessionState.Temporary(clientId, user, _options.MaxQueuedMessages), false);
            }

            var created = MqttSessionState.Create(SessionDirectory, clientId, user, _options.MaxQueuedMessages);
            _kept[clientId] = created;
            return (created, false);
        }
    }

    internal MacbethBroker Broker => _broker;

    internal MqttServerOptions Options => _options;

    internal bool Authenticate(string? username, string? password)
    {
        if (_options.Users.Count > 0)
        {
            return username is not null
                && password is not null
                && _options.Users.TryGetValue(username, out var storedHash)
                && Macbeth.Core.Security.PasswordHasher.Verify(password, storedHash);
        }

        if (_options.Username is null)
        {
            return true;
        }

        return string.Equals(username, _options.Username, StringComparison.Ordinal)
            && FixedTimeEquals(password, _options.Password);
    }

    private static bool FixedTimeEquals(string? left, string? right) =>
        left is null || right is null
            ? left == right
            : CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(left), Encoding.UTF8.GetBytes(right));

    internal void Claim(string clientId, MqttSession session)
    {
        MqttSession? previous = null;
        _clients.AddOrUpdate(clientId, session, (_, old) =>
        {
            previous = old;
            return session;
        });

        if (previous is not null)
        {
            // Stop delivering to the older connection at once, then close it.
            _sessions.TryRemove(previous.Id, out _);
            previous.Close();
        }
    }

    internal void Unregister(MqttSession session)
    {
        _sessions.TryRemove(session.Id, out _);
        if (session.ClientId is { Length: > 0 } clientId)
        {
            _clients.TryRemove(new KeyValuePair<string, MqttSession>(clientId, session));
        }
    }

    private async Task AcceptLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener!.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or SocketException)
            {
                break;
            }

            if (_sessions.Count >= _options.MaxConnections)
            {
                client.Close();
                continue;
            }

            var session = new MqttSession(this, client);
            _sessions[session.Id] = session;
            _ = session.RunAsync(cancellationToken);
        }
    }

    private void OnMessagePublished(MessageEnvelope message)
    {
        List<MqttSessionState> kept;
        lock (_keptGate)
        {
            kept = [.. _kept.Values];
        }

        // Kept sessions, connected or not; then the connections whose state ends with them.
        foreach (var state in kept)
        {
            state.Offer(message);
        }

        foreach (var session in _sessions.Values)
        {
            if (session.State is { Persistent: false } temporary)
            {
                temporary.Offer(message);
            }
        }
    }
}

/// <summary>One client connection. All outbound packets go through a single writer loop, which keeps their order.</summary>
internal sealed class MqttSession
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(10);

    private readonly MqttServer _server;
    private readonly TcpClient _tcp;
    private readonly Channel<byte[]> _outbound;
    private ConnectPacket? _connect;
    private bool _accepted;

    public MqttSession(MqttServer server, TcpClient tcp)
    {
        _server = server;
        _tcp = tcp;
        Id = Guid.NewGuid();
        _outbound = Channel.CreateBounded<byte[]>(new BoundedChannelOptions(server.Options.OutboundQueueCapacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    public Guid Id { get; }

    /// <summary>Client id of an accepted connection. Null until CONNECT has been accepted.</summary>
    public string? ClientId => _accepted ? _connect?.ClientId : null;

    /// <summary>Null until CONNECT has been accepted.</summary>
    public MqttSessionState? State { get; private set; }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        Stream stream = _tcp.GetStream();
        Task? writer = null;
        var clean = false;

        try
        {
            if (_server.Options.Certificate is { } certificate)
            {
                // TLS handshake before any MQTT byte is read. Failures end the connection without a CONNACK.
                var tls = new SslStream(stream, leaveInnerStreamOpen: false);
                await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = certificate,
                    ClientCertificateRequired = _server.Options.RequireClientCertificate,
                    EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13 | System.Security.Authentication.SslProtocols.Tls12,
                }, cancellationToken).ConfigureAwait(false);
                stream = tls;
            }

            writer = WriteLoopAsync(stream, cancellationToken);

            using (var connectTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
            {
                connectTimeout.CancelAfter(ConnectTimeout);
                var first = await MqttCodec.ReadPacketAsync(stream, _server.Options.MaxPacketBytes, connectTimeout.Token).ConfigureAwait(false);
                if (first.Type != MqttCodec.Connect)
                {
                    throw new MqttProtocolException("The first packet must be CONNECT.");
                }

                _connect = MqttCodec.ParseConnect(first.Body);
            }

            if (_connect.ProtocolLevel != MqttCodec.ProtocolLevel311)
            {
                await EnqueueAsync(MqttCodec.BuildConnAck(false, 0x01), cancellationToken).ConfigureAwait(false);
                return;
            }

            if (!_server.Authenticate(_connect.Username, _connect.Password))
            {
                await EnqueueAsync(MqttCodec.BuildConnAck(false, 0x05), cancellationToken).ConfigureAwait(false);
                return;
            }

            if (_connect.ClientId.Length == 0 && !_connect.CleanSession)
            {
                await EnqueueAsync(MqttCodec.BuildConnAck(false, 0x02), cancellationToken).ConfigureAwait(false);
                return;
            }

            _accepted = true;
            if (_connect.ClientId.Length > 0)
            {
                _server.Claim(_connect.ClientId, this);
            }

            var (state, present) = _server.OpenState(_connect.ClientId, _connect.Username, _connect.CleanSession);
            await EnqueueAsync(MqttCodec.BuildConnAck(present, returnCode: 0x00), cancellationToken).ConfigureAwait(false);
            // Attached after CONNACK is queued, so that redelivered messages follow it.
            State = state;
            state.Attach(this, TrySend);

            var keepAlive = _connect.KeepAliveSeconds;
            while (!cancellationToken.IsCancellationRequested)
            {
                using var readTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                if (keepAlive > 0)
                {
                    readTimeout.CancelAfter(TimeSpan.FromSeconds(keepAlive * 1.5));
                }

                var packet = await MqttCodec.ReadPacketAsync(stream, _server.Options.MaxPacketBytes, readTimeout.Token).ConfigureAwait(false);
                if (packet.Type == MqttCodec.Disconnect)
                {
                    clean = true;
                    break;
                }

                await HandleAsync(packet, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is EndOfStreamException or IOException or ObjectDisposedException or MqttProtocolException or OperationCanceledException or TimeoutException)
        {
            clean = false;
        }
        finally
        {
            // Last will is published only for an accepted connection that ends without DISCONNECT,
            // and only on a topic the client may publish to.
            if (!clean && _accepted && _connect?.WillTopic is { } willTopic && TopicMatcher.IsValidTopicName(willTopic) && !IsReserved(willTopic)
                && (_server.Options.Acl?.IsAllowed(_connect.Username, Macbeth.Core.Security.AclAction.Publish, willTopic) ?? true))
            {
                try
                {
                    _server.Broker.Publish(
                        new MessageEnvelope(willTopic, _connect.WillPayload ?? [], DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
                        _connect.WillRetain);
                }
                catch (Exception ex) when (ex is IOException or TimeoutException)
                {
                    // a cluster follower cannot publish: the will is lost
                }
            }

            State?.Detach(this);
            _outbound.Writer.TryComplete();
            try
            {
                if (writer is not null)
                {
                    await writer.ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or OperationCanceledException)
            {
                // the socket is already gone
            }

            Close();
            _server.Unregister(this);
        }
    }

    /// <summary>Queues a packet without waiting. A consumer too slow to drain its queue is disconnected.</summary>
    private bool TrySend(byte[] packet)
    {
        if (_outbound.Writer.TryWrite(packet))
        {
            return true;
        }

        Close();
        return false;
    }

    public void Close()
    {
        try
        {
            _tcp.Close();
        }
        catch (ObjectDisposedException)
        {
            // already closed
        }
    }

    private async Task HandleAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        switch (packet.Type)
        {
            case MqttCodec.Publish:
                await HandlePublishAsync(packet, cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.PubRel:
            {
                var packetId = MqttCodec.ReadPacketId(packet.Body);
                State!.ReleaseInbound(packetId);
                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.PubComp, packetId), cancellationToken).ConfigureAwait(false);
                break;
            }

            case MqttCodec.Subscribe:
                await HandleSubscribeAsync(packet, cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.Unsubscribe:
            {
                var (packetId, filters) = MqttCodec.ParseUnsubscribe(packet.Body);
                foreach (var filter in filters)
                {
                    State!.Unsubscribe(filter);
                }

                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.UnsubAck, packetId), cancellationToken).ConfigureAwait(false);
                break;
            }

            case MqttCodec.PingReq:
                await EnqueueAsync(MqttCodec.BuildPingResp(), cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.PubAck:
                State!.Complete(MqttCodec.ReadPacketId(packet.Body), 1);
                break;

            case MqttCodec.PubRec:
                State!.Received(MqttCodec.ReadPacketId(packet.Body));
                break;

            case MqttCodec.PubComp:
                State!.Complete(MqttCodec.ReadPacketId(packet.Body), 2);
                break;

            default:
                throw new MqttProtocolException($"Unexpected packet type {packet.Type}.");
        }
    }

    private async Task HandlePublishAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        var publish = MqttCodec.ParsePublish(packet.Flags, packet.Body);
        if (!TopicMatcher.IsValidTopicName(publish.Topic))
        {
            throw new MqttProtocolException("PUBLISH topic must not contain wildcards.");
        }

        switch (publish.Qos)
        {
            case 0:
                PublishToBroker(publish);
                break;

            case 1:
                PublishToBroker(publish);
                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.PubAck, publish.PacketId!.Value), cancellationToken).ConfigureAwait(false);
                break;

            case 2:
                // Published on arrival; the id is remembered until PUBREL so that a retransmission is not appended twice.
                if (!State!.HasInbound(publish.PacketId!.Value))
                {
                    if (State.InboundCount >= _server.Options.MaxPendingQos2)
                    {
                        throw new MqttProtocolException("Too many QoS 2 publishes waiting for PUBREL.");
                    }

                    PublishToBroker(publish);
                    State.AddInbound(publish.PacketId.Value);
                }

                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.PubRec, publish.PacketId.Value), cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    /// <summary>Exchange records are written only through the broker's exchange API; publishes there are dropped.</summary>
    private static bool IsReserved(string topic) => topic.StartsWith(ExchangeRegistry.TopicPrefix, StringComparison.Ordinal);

    private void PublishToBroker(PublishPacket publish)
    {
        var acl = _server.Options.Acl;
        if (IsReserved(publish.Topic) || acl is not null && !acl.IsAllowed(_connect?.Username, Macbeth.Core.Security.AclAction.Publish, publish.Topic))
        {
            return;
        }

        var envelope = new MessageEnvelope(publish.Topic, publish.Payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()) { DeliveryQos = publish.Qos };
        _server.Broker.Publish(envelope, publish.Retain);
    }

    private async Task HandleSubscribeAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        var (packetId, requests) = MqttCodec.ParseSubscribe(packet.Body);
        var codes = new byte[requests.Count];
        var retainedToSend = new List<(string Filter, byte Qos)>();

        for (var i = 0; i < requests.Count; i++)
        {
            var request = requests[i];
            var aclAllowed = _server.Options.Acl?.IsAllowed(_connect?.Username, Macbeth.Core.Security.AclAction.Subscribe, request.Filter) ?? true;
            if (!TopicMatcher.IsValidFilter(request.Filter) || request.RequestedQos > 2 || !aclAllowed)
            {
                codes[i] = 0x80;
                continue;
            }

            var granted = request.RequestedQos;
            if (!State!.Subscribe(request.Filter, granted, _server.Options.MaxSubscriptionsPerSession))
            {
                codes[i] = 0x80;
                continue;
            }

            codes[i] = granted;
            retainedToSend.Add((request.Filter, granted));
        }

        await EnqueueAsync(MqttCodec.BuildSubAck(packetId, codes), cancellationToken).ConfigureAwait(false);

        foreach (var (filter, granted) in retainedToSend)
        {
            foreach (var retained in _server.Broker.GetRetained(filter))
            {
                State!.SendRetained(retained, granted);
            }
        }
    }

    private ValueTask EnqueueAsync(byte[] packet, CancellationToken cancellationToken) =>
        _outbound.Writer.WriteAsync(packet, cancellationToken);

    private async Task WriteLoopAsync(Stream stream, CancellationToken cancellationToken)
    {
        await foreach (var packet in _outbound.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            await stream.WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            await stream.FlushAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
