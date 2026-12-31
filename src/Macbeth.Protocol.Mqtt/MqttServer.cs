using System.Net.Security;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Channels;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Macbeth.Core;
using Macbeth.Core.Security;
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
/// MQTT 3.1.1 and 5 facade over <see cref="MacbethBroker"/>.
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
        // MQTT 5 sessions expire on their own interval, so this runs also without the option.
        _ = Task.Run(() => ExpireLoopAsync(_options.SessionExpiry ?? TimeSpan.FromMinutes(1), _cts.Token));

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
        foreach (var will in _wills.Keys) CancelWill(will);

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

    private bool Expired(MqttSessionState state)
    {
        if (state.OfflineSinceMs is not { } since) return false;
        // The interval of an MQTT 5 client, never longer than the option of the server.
        var limit = _options.SessionExpiry;
        if (state.ExpirySeconds is { } seconds && seconds != uint.MaxValue && (limit is null || TimeSpan.FromSeconds(seconds) < limit))
        {
            limit = TimeSpan.FromSeconds(seconds);
        }

        return limit is { } expiry && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - since > (long)expiry.TotalMilliseconds;
    }

    // Wills of MQTT 5 waiting for their delay, by client id.
    private readonly ConcurrentDictionary<string, (CancellationTokenSource Cancel, Action Publish)> _wills = new(StringComparer.Ordinal);

    internal void DelayWill(string clientId, TimeSpan delay, Action publish)
    {
        var cancel = new CancellationTokenSource();
        CancelWill(clientId);
        _wills[clientId] = (cancel, publish);
        _ = Task.Delay(delay, cancel.Token).ContinueWith(_ =>
        {
            if (_wills.TryRemove(new KeyValuePair<string, (CancellationTokenSource, Action)>(clientId, (cancel, publish)))) publish();
        }, CancellationToken.None, TaskContinuationOptions.OnlyOnRanToCompletion, TaskScheduler.Default);
    }

    /// <summary>The client is back: with its session the will is dropped, with a new one it is published now.</summary>
    internal void CancelWill(string clientId, bool publishNow = false)
    {
        if (_wills.TryRemove(clientId, out var will))
        {
            will.Cancel.Cancel();
            if (publishNow) will.Publish();
        }
    }

    /// <summary>True when another connection has this client id now.</summary>
    internal bool TakenOver(string clientId, MqttSession session) => _clients.TryGetValue(clientId, out var other) && other != session;

    /// <summary>A session whose interval is 0 ends with its connection.</summary>
    internal void Forget(MqttSessionState state)
    {
        lock (_keptGate)
        {
            if (_kept.TryGetValue(state.ClientId, out var kept) && kept == state)
            {
                state.Delete();
                _kept.Remove(state.ClientId);
            }
        }
    }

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
    internal (MqttSessionState State, bool Present) OpenState(string clientId, string? user, bool cleanSession, uint? expirySeconds = null)
    {
        // 3.1.1: kept unless the session is clean. 5: clean start discards, the interval says whether to keep.
        var keep = expirySeconds is { } seconds ? seconds > 0 : !cleanSession;
        lock (_keptGate)
        {
            if (_kept.TryGetValue(clientId, out var kept))
            {
                if (!cleanSession && !Expired(kept) && string.Equals(kept.User, user, StringComparison.Ordinal))
                {
                    kept.SetExpiry(expirySeconds);
                    return (kept, true);
                }

                kept.Delete();
                _kept.Remove(clientId);
            }

            if (!keep || _kept.Count >= _options.MaxPersistentSessions)
            {
                return (MqttSessionState.Temporary(clientId, user, _options.MaxQueuedMessages), false);
            }

            var created = MqttSessionState.Create(SessionDirectory, clientId, user, _options.MaxQueuedMessages);
            created.SetExpiry(expirySeconds);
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
            previous.End(0x8E); // session taken over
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

        var live = _sessions.Values.Select(s => s.State).Where(s => s is { Persistent: false }).Select(s => s!).ToList();
        foreach (var temporary in live)
        {
            temporary.Offer(message);
        }

        DispatchShared(message, [.. kept, .. live]);
    }

    // Whose turn it is in each shared subscription.
    private readonly Dictionary<string, uint> _turns = new(StringComparer.Ordinal);

    /// <summary>One copy for each shared subscription that matches: members take turns, connected ones first.</summary>
    private void DispatchShared(MessageEnvelope message, List<MqttSessionState> states)
    {
        var groups = new Dictionary<string, List<MqttSessionState>>(StringComparer.Ordinal);
        foreach (var state in states)
        {
            foreach (var filter in state.SharedMatches(message.Topic))
            {
                if (!groups.TryGetValue(filter, out var members)) groups[filter] = members = [];
                members.Add(state);
            }
        }

        foreach (var (filter, members) in groups)
        {
            var connected = members.Where(m => m.Connected).ToList();
            var from = connected.Count > 0 ? connected : members;
            from.Sort(static (a, b) => string.CompareOrdinal(a.ClientId, b.ClientId));
            uint turn;
            lock (_turns)
            {
                _turns.TryGetValue(filter, out turn);
                _turns[filter] = turn + 1;
            }

            from[(int)(turn % (uint)from.Count)].OfferShared(message, filter);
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
    private bool _closeWhenDrained;
    private bool _publishWill = true;
    private uint _expirySeconds;
    private int _receiveMaximum = 65535;
    private int _clientMaxPacket = int.MaxValue;
    private readonly Dictionary<ushort, string> _aliases = [];
    private const ushort TopicAliasMaximum = 16;

    private bool V5 => _connect?.ProtocolLevel == MqttCodec.ProtocolLevel5;

    /// <summary>Closes the connection, telling an MQTT 5 client why.</summary>
    public void End(byte reason)
    {
        if (!_accepted || !V5 || !_outbound.Writer.TryWrite(MqttCodec.BuildDisconnect(reason)))
        {
            Close();
            return;
        }

        _closeWhenDrained = true;
        _outbound.Writer.TryComplete();
        _ = Task.Delay(TimeSpan.FromSeconds(2)).ContinueWith(_ => Close(), TaskScheduler.Default);
    }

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

            if (!await OpenAsync(stream, cancellationToken).ConfigureAwait(false))
            {
                return;
            }

            var keepAlive = _connect.KeepAliveSeconds;
            while (!cancellationToken.IsCancellationRequested)
            {
                using var readTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                if (keepAlive > 0)
                {
                    readTimeout.CancelAfter(TimeSpan.FromSeconds(keepAlive * 1.5));
                }

                RawPacket packet;
                try
                {
                    packet = await MqttCodec.ReadPacketAsync(stream, _server.Options.MaxPacketBytes, readTimeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    End(0x8D); // keep alive timeout
                    throw;
                }

                if (packet.Type == MqttCodec.Disconnect)
                {
                    clean = true;
                    HandleDisconnect(packet.Body);
                    break;
                }

                await HandleAsync(packet, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is EndOfStreamException or IOException or ObjectDisposedException or MqttProtocolException or OperationCanceledException or TimeoutException)
        {
            clean = false;
            if (ex is MqttProtocolException protocol) End(protocol.Reason);
        }
        finally
        {
            SendWill(clean);
            State?.Detach(this);
            // MQTT 5, interval 0: the session ends here, unless another connection has taken it.
            if (State is { Persistent: true } ended && V5 && _expirySeconds == 0 && !_server.TakenOver(ended.ClientId, this))
            {
                _server.Forget(ended);
            }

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
                var (packetId, filters) = MqttCodec.ParseUnsubscribe(packet.Body, _connect!.ProtocolLevel);
                var reasons = filters.Select(filter => State!.Unsubscribe(filter) ? (byte)0x00 : (byte)0x11).ToArray();
                await EnqueueAsync(V5
                    ? MqttCodec.BuildAck5(MqttCodec.UnsubAck, packetId, reasons)
                    : MqttCodec.PacketIdOnly(MqttCodec.UnsubAck, packetId), cancellationToken).ConfigureAwait(false);
                break;
            }

            case MqttCodec.Auth when V5:
                await ReauthenticateAsync(packet.Body, cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.PingReq:
                await EnqueueAsync(MqttCodec.BuildPingResp(), cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.PubAck:
                State!.Complete(MqttCodec.ReadPacketId(packet.Body), 1);
                break;

            case MqttCodec.PubRec:
                if (V5 && packet.Body.Length > 2 && packet.Body[2] >= 0x80) State!.Refused(MqttCodec.ReadPacketId(packet.Body));
                else State!.Received(MqttCodec.ReadPacketId(packet.Body));
                break;

            case MqttCodec.PubComp:
                State!.Complete(MqttCodec.ReadPacketId(packet.Body), 2);
                break;

            default:
                throw new MqttProtocolException($"Unexpected packet type {packet.Type}.");
        }
    }

    /// <summary>Checks CONNECT, answers CONNACK and attaches the session. False when the connection is refused.</summary>
    private async Task<bool> OpenAsync(Stream stream, CancellationToken cancellationToken)
    {
        var connect = _connect!;
        async Task<bool> RefuseAsync(byte code311, byte reason5)
        {
            await EnqueueAsync(V5 ? MqttCodec.BuildConnAck5(false, reason5, []) : MqttCodec.BuildConnAck(false, code311), cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (connect.ProtocolLevel > MqttCodec.ProtocolLevel5)
        {
            await EnqueueAsync(MqttCodec.BuildConnAck5(false, 0x84, []), cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (connect.ProtocolLevel is not (MqttCodec.ProtocolLevel311 or MqttCodec.ProtocolLevel5))
        {
            return await RefuseAsync(0x01, 0x84).ConfigureAwait(false);
        }

        var properties = V5 ? MqttProperties.Read(connect.Properties) : [];
        byte[]? signature = null;
        if (properties.Any(p => p.Id == MqttProperties.AuthenticationMethod))
        {
            if (Text(properties, MqttProperties.AuthenticationMethod) != ScramSha256.Mechanism || _server.Options.Users.Count == 0)
            {
                return await RefuseAsync(0x05, 0x8C).ConfigureAwait(false);
            }

            string? user;
            (user, signature) = await ScramAsync(stream, properties, cancellationToken).ConfigureAwait(false);
            if (signature is null || (connect.Username is { } named && named != user))
            {
                return await RefuseAsync(0x05, 0x86).ConfigureAwait(false);
            }

            // From here on the session and the ACL know this user.
            _connect = connect = connect with { Username = user };
        }
        else if (!_server.Authenticate(connect.Username, connect.Password))
        {
            return await RefuseAsync(0x05, 0x86).ConfigureAwait(false);
        }

        var clientId = connect.ClientId;
        var assigned = V5 && clientId.Length == 0;
        if (!V5 && clientId.Length == 0 && !connect.CleanSession)
        {
            return await RefuseAsync(0x02, 0x85).ConfigureAwait(false);
        }

        if (assigned)
        {
            clientId = "macbeth-" + Id.ToString("N");
            _connect = connect = connect with { ClientId = clientId };
        }

        _expirySeconds = properties.Number(MqttProperties.SessionExpiry) ?? 0;
        _receiveMaximum = (int)(properties.Number(MqttProperties.ReceiveMaximum) ?? 65535);
        var aliasMaximum = (int)(properties.Number(MqttProperties.TopicAliasMaximum) ?? 0);
        _clientMaxPacket = (int)Math.Min(properties.Number(MqttProperties.MaximumPacketSize) ?? int.MaxValue, int.MaxValue);
        if (_receiveMaximum == 0 || _clientMaxPacket == 0)
        {
            return await RefuseAsync(0x02, 0x82).ConfigureAwait(false);
        }

        _accepted = true;
        if (clientId.Length > 0)
        {
            _server.Claim(clientId, this);
            _server.CancelWill(clientId, publishNow: connect.CleanSession);
        }

        var (state, present) = _server.OpenState(clientId, connect.Username, connect.CleanSession, V5 ? _expirySeconds : null);
        byte[] answer;
        if (!V5)
        {
            answer = MqttCodec.BuildConnAck(present, returnCode: 0x00);
        }
        else
        {
            var limits = new List<MqttProperties.Property>
            {
                MqttProperties.UInt16(MqttProperties.ReceiveMaximum, (ushort)Math.Clamp(_server.Options.MaxPendingQos2, 1, 65535)),
                MqttProperties.UInt32(MqttProperties.MaximumPacketSize, (uint)_server.Options.MaxPacketBytes),
                MqttProperties.UInt16(MqttProperties.TopicAliasMaximum, TopicAliasMaximum),
                MqttProperties.Byte(MqttProperties.SubscriptionIdentifierAvailable, 1),
                MqttProperties.Byte(MqttProperties.SharedSubscriptionAvailable, 1),
            };
            if (properties.Number(MqttProperties.RequestResponseInformation) == 1)
            {
                limits.Add(MqttProperties.String(MqttProperties.ResponseInformation, $"reply/{clientId}/"));
            }
            if (assigned) limits.Add(MqttProperties.String(MqttProperties.AssignedClientId, clientId));
            if (signature is not null)
            {
                _scram = true;
                limits.AddRange(ScramProperties(signature));
            }
            if (_server.Options.SessionExpiry is { } cap && _expirySeconds > cap.TotalSeconds)
            {
                limits.Add(MqttProperties.UInt32(MqttProperties.SessionExpiry, (uint)cap.TotalSeconds));
            }

            answer = MqttCodec.BuildConnAck5(present, 0x00, MqttProperties.Join(limits));
        }

        await EnqueueAsync(answer, cancellationToken).ConfigureAwait(false);
        // Attached after CONNACK is queued, so that redelivered messages follow it.
        State = state;
        state.Attach(this, TrySend, connect.ProtocolLevel, _receiveMaximum, _clientMaxPacket, aliasMaximum);
        return true;
    }

    // Set when the connection authenticated with SCRAM: only then may it do so again.
    private bool _scram;
    private ScramSha256? _reauthentication;

    private static string? Text(List<MqttProperties.Property> properties, byte id)
    {
        foreach (var p in properties)
        {
            if (p.Id == id) return p.Text;
        }

        return null;
    }

    private static ReadOnlySpan<byte> Data(List<MqttProperties.Property> properties)
    {
        foreach (var p in properties)
        {
            if (p.Id == MqttProperties.AuthenticationData) return p.Value.Span[2..];
        }

        return [];
    }

    private static MqttProperties.Property[] ScramProperties(byte[] data) =>
    [
        MqttProperties.String(MqttProperties.AuthenticationMethod, ScramSha256.Mechanism),
        MqttProperties.String(MqttProperties.AuthenticationData, Encoding.UTF8.GetString(data)),
    ];

    private ScramSha256? StartScram(List<MqttProperties.Property> properties) =>
        ScramSha256.Start(Data(properties), user => _server.Options.Users.TryGetValue(user, out var hash) ? hash : null);

    private static (byte Reason, List<MqttProperties.Property> Properties) ReadAuth(byte[] body)
    {
        if (body.Length < 2) return (body.Length == 0 ? (byte)0 : body[0], []);
        var at = 1;
        while (at < body.Length && (body[at] & 0x80) != 0) at++;
        return (body[0], MqttProperties.Read(body.AsMemory(Math.Min(at + 1, body.Length))));
    }

    /// <summary>The SCRAM exchange that follows CONNECT: who proved to be who, and the signature for CONNACK.</summary>
    private async Task<(string? User, byte[]? Signature)> ScramAsync(Stream stream, List<MqttProperties.Property> connect, CancellationToken cancellationToken)
    {
        if (StartScram(connect) is not { } scram) return (null, null);
        await EnqueueAsync(MqttCodec.BuildAuth(0x18, MqttProperties.Join(ScramProperties(scram.Challenge))), cancellationToken).ConfigureAwait(false);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(ConnectTimeout);
        var packet = await MqttCodec.ReadPacketAsync(stream, _server.Options.MaxPacketBytes, limit.Token).ConfigureAwait(false);
        if (packet.Type != MqttCodec.Auth) return (null, null);
        var (reason, properties) = ReadAuth(packet.Body);
        return reason == 0x18 && Text(properties, MqttProperties.AuthenticationMethod) == ScramSha256.Mechanism
            ? (scram.User, scram.Finish(Data(properties)))
            : (null, null);
    }

    /// <summary>AUTH on an open connection: the same user proves itself again.</summary>
    private async Task ReauthenticateAsync(byte[] body, CancellationToken cancellationToken)
    {
        var (reason, properties) = ReadAuth(body);
        if (!_scram || Text(properties, MqttProperties.AuthenticationMethod) != ScramSha256.Mechanism)
        {
            throw new MqttProtocolException("This connection did not authenticate with that method.") { Reason = 0x8C };
        }

        if (reason == 0x19 && _reauthentication is null && StartScram(properties) is { } scram && scram.User == _connect!.Username)
        {
            _reauthentication = scram;
            await EnqueueAsync(MqttCodec.BuildAuth(0x18, MqttProperties.Join(ScramProperties(scram.Challenge))), cancellationToken).ConfigureAwait(false);
        }
        else if (reason == 0x18 && _reauthentication?.Finish(Data(properties)) is { } signature)
        {
            _reauthentication = null;
            await EnqueueAsync(MqttCodec.BuildAuth(0x00, MqttProperties.Join(ScramProperties(signature))), cancellationToken).ConfigureAwait(false);
        }
        else
        {
            throw new MqttProtocolException("Authentication failed.") { Reason = 0x87 };
        }
    }

    /// <summary>DISCONNECT: MQTT 5 may ask for the will and change the session expiry interval.</summary>
    private void HandleDisconnect(byte[] body)
    {
        _publishWill = V5 && body.Length > 0 && body[0] != 0x00;
        if (!V5 || body.Length < 2) return;
        var at = 1;
        while (at < body.Length && (body[at] & 0x80) != 0) at++;
        if (MqttProperties.Read(body.AsMemory(Math.Min(at + 1, body.Length))).Number(MqttProperties.SessionExpiry) is { } expiry)
        {
            if (_expirySeconds == 0 && expiry != 0) throw new MqttProtocolException("The session expiry interval was 0 and cannot be changed now.");
            _expirySeconds = expiry;
            State?.SetExpiry(expiry);
        }
    }

    /// <summary>
    /// The last will: for an accepted connection that ends without DISCONNECT (or, in MQTT 5, with one that asks for it),
    /// and only on a topic the client may publish to. MQTT 5 can delay it, and a client back in time cancels it.
    /// </summary>
    private void SendWill(bool disconnected)
    {
        if ((disconnected && !_publishWill) || !_accepted || _connect?.WillTopic is not { } topic || !TopicMatcher.IsValidTopicName(topic) || IsReserved(topic)
            || !(_server.Options.Acl?.IsAllowed(_connect.Username, Macbeth.Core.Security.AclAction.Publish, topic) ?? true))
        {
            return;
        }

        var (connect, broker) = (_connect, _server.Broker);
        var properties = V5 ? MqttProperties.Read(connect.WillProperties) : [];
        var travelling = Travelling(properties, connect.WillRetain, connect.WillQos);
        void Publish()
        {
            try
            {
                broker.Publish(
                    new MessageEnvelope(topic, connect.WillPayload ?? [], DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()) { Properties = travelling },
                    connect.WillRetain);
            }
            catch (Exception ex) when (ex is IOException or TimeoutException or ObjectDisposedException or NotSupportedException)
            {
                // a cluster follower cannot publish: the will is lost
            }
        }

        var delay = Math.Min(properties.Number(MqttProperties.WillDelay) ?? 0, _expirySeconds);
        if (delay == 0)
        {
            Publish();
        }
        else if (!_server.TakenOver(connect.ClientId, this))
        {
            _server.DelayWill(connect.ClientId, TimeSpan.FromSeconds(delay), Publish);
        }
    }

    /// <summary>What goes with a message of this client to its subscribers.</summary>
    private byte[] Travelling(List<MqttProperties.Property> properties, bool retain, byte qos)
    {
        var list = MqttProperties.Forwarded(properties).ToList();
        if (retain) list.Add(new(MqttProperties.Retained, ReadOnlyMemory<byte>.Empty));
        if (retain && qos < 2) list.Add(MqttProperties.Byte(MqttProperties.Qos, qos));
        if (State?.HasNoLocal == true) list.Add(MqttProperties.String(MqttProperties.Origin, _connect!.ClientId));
        return MqttProperties.Join(list);
    }

    private async Task HandlePublishAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        var publish = MqttCodec.ParsePublish(packet.Flags, packet.Body, _connect!.ProtocolLevel);
        var properties = V5 ? MqttProperties.Read(publish.Properties) : [];
        var topic = publish.Topic;
        if (properties.Any(p => p.Id == MqttProperties.SubscriptionIdentifier))
        {
            throw new MqttProtocolException("A client does not send subscription identifiers.");
        }

        if (properties.Number(MqttProperties.TopicAlias) is { } alias)
        {
            if (alias == 0 || alias > TopicAliasMaximum) throw new MqttProtocolException("Topic alias out of range.") { Reason = 0x94 };
            if (topic.Length > 0) _aliases[(ushort)alias] = topic;
            else if (!_aliases.TryGetValue((ushort)alias, out topic!)) throw new MqttProtocolException("Unknown topic alias.");
        }

        if (!TopicMatcher.IsValidTopicName(topic))
        {
            throw new MqttProtocolException("PUBLISH topic must not contain wildcards.");
        }

        var acl = _server.Options.Acl;
        var allowed = !IsReserved(topic) && (acl is null || acl.IsAllowed(_connect.Username, Macbeth.Core.Security.AclAction.Publish, topic));
        void Forward()
        {
            if (!allowed) return;
            var envelope = new MessageEnvelope(topic, publish.Payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
            {
                DeliveryQos = publish.Qos,
                Properties = Travelling(properties, publish.Retain, publish.Qos),
            };
            _server.Broker.Publish(envelope, publish.Retain);
        }

        // 3.1.1 cannot say that a publish was refused: it is acknowledged and dropped. 5 says "not authorized".
        byte[] Ack(byte type) => V5 && !allowed
            ? MqttCodec.BuildAckWithReason(type, publish.PacketId!.Value, 0x87)
            : MqttCodec.PacketIdOnly(type, publish.PacketId!.Value);

        switch (publish.Qos)
        {
            case 0:
                Forward();
                break;

            case 1:
                Forward();
                await EnqueueAsync(Ack(MqttCodec.PubAck), cancellationToken).ConfigureAwait(false);
                break;

            case 2:
                // Published on arrival; the id is remembered until PUBREL so that a retransmission is not appended twice.
                if (!State!.HasInbound(publish.PacketId!.Value) && !(V5 && !allowed))
                {
                    if (State.InboundCount >= _server.Options.MaxPendingQos2)
                    {
                        throw new MqttProtocolException("Too many QoS 2 publishes waiting for PUBREL.") { Reason = 0x93 };
                    }

                    Forward();
                    State.AddInbound(publish.PacketId.Value);
                }

                await EnqueueAsync(Ack(MqttCodec.PubRec), cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    /// <summary>Exchange records are written only through the broker's exchange API; publishes there are dropped.</summary>
    private static bool IsReserved(string topic) => ExchangeRegistry.IsReserved(topic);

    private async Task HandleSubscribeAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        var (packetId, requests) = MqttCodec.ParseSubscribe(packet.Body, _connect!.ProtocolLevel, out var properties);
        uint identifier = 0;
        if (V5)
        {
            var given = MqttProperties.Read(properties).Where(p => p.Id == MqttProperties.SubscriptionIdentifier).ToList();
            if (given.Count > 1 || (given.Count == 1 && (identifier = MqttProperties.ReadVariable(given[0])) == 0))
            {
                throw new MqttProtocolException("One subscription identifier, not zero.");
            }
        }

        var codes = new byte[requests.Count];
        var retainedToSend = new List<(string Filter, byte Qos, bool NoLocal)>();

        for (var i = 0; i < requests.Count; i++)
        {
            var request = requests[i];
            var shared = request.Filter.StartsWith(MqttSessionState.SharePrefix, StringComparison.Ordinal);
            var filter = shared ? MqttSessionState.SharedFilter(request.Filter) : request.Filter;
            if (shared && (request.Options & 0x04) != 0)
            {
                throw new MqttProtocolException("No local is not allowed on a shared subscription.");
            }

            if (filter is null || !TopicMatcher.IsValidFilter(filter) || request.RequestedQos > 2)
            {
                codes[i] = (byte)(V5 ? 0x8F : 0x80);
                continue;
            }

            if (!(_server.Options.Acl?.IsAllowed(_connect.Username, Macbeth.Core.Security.AclAction.Subscribe, filter) ?? true))
            {
                codes[i] = (byte)(V5 ? 0x87 : 0x80);
                continue;
            }

            var granted = request.RequestedQos;
            if (!State!.Subscribe(request.Filter, granted, _server.Options.MaxSubscriptionsPerSession, request.Options, out var existed, identifier))
            {
                codes[i] = (byte)(V5 ? 0x97 : 0x80);
                continue;
            }

            codes[i] = granted;
            // Retain handling: 0 always, 1 only for a new subscription, 2 never.
            var handling = (request.Options >> 4) & 0x03;
            // A shared subscription gets no retained messages.
            if (!shared && (handling == 0 || (handling == 1 && !existed)))
            {
                retainedToSend.Add((request.Filter, granted, (request.Options & 0x04) != 0));
            }
        }

        await EnqueueAsync(V5 ? MqttCodec.BuildAck5(MqttCodec.SubAck, packetId, codes) : MqttCodec.BuildSubAck(packetId, codes), cancellationToken).ConfigureAwait(false);

        foreach (var (filter, granted, noLocal) in retainedToSend)
        {
            foreach (var retained in _server.Broker.GetRetained(filter))
            {
                State!.SendRetained(retained, granted, noLocal, identifier);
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

        if (_closeWhenDrained) Close();
    }
}
