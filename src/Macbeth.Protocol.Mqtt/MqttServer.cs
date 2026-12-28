using System.Net.Security;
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
/// Subscriptions receive live pushes and retained messages. Outbound QoS is capped at 1.
/// </summary>
public sealed class MqttServer : IAsyncDisposable
{
    private readonly MacbethBroker _broker;
    private readonly MqttServerOptions _options;
    private readonly ConcurrentDictionary<Guid, MqttSession> _sessions = new();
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
        _broker.MessagePublished += OnMessagePublished;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _acceptLoop = Task.Run(() => AcceptLoopAsync(_cts.Token));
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
            && string.Equals(password, _options.Password, StringComparison.Ordinal);
    }

    internal void Unregister(Guid id) => _sessions.TryRemove(id, out _);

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

            var session = new MqttSession(this, client);
            _sessions[session.Id] = session;
            _ = session.RunAsync(cancellationToken);
        }
    }

    private void OnMessagePublished(MessageEnvelope message)
    {
        foreach (var session in _sessions.Values)
        {
            session.OnPublished(message);
        }
    }
}

/// <summary>One client connection. All outbound packets go through a single writer loop, which keeps their order.</summary>
internal sealed class MqttSession
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(10);

    private readonly MqttServer _server;
    private readonly TcpClient _tcp;
    private readonly Dictionary<string, byte> _subscriptions = new(StringComparer.Ordinal);
    private readonly object _subscriptionGate = new();
    private readonly Dictionary<ushort, PublishPacket> _pendingQos2 = new();
    private readonly Channel<byte[]> _outbound;
    private ConnectPacket? _connect;
    private int _packetId;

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

            await EnqueueAsync(MqttCodec.BuildConnAck(sessionPresent: false, returnCode: 0x00), cancellationToken).ConfigureAwait(false);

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
        catch (Exception ex) when (ex is EndOfStreamException or IOException or ObjectDisposedException or MqttProtocolException or OperationCanceledException)
        {
            clean = false;
        }
        finally
        {
            // Last will is published only when the connection ends without DISCONNECT.
            if (!clean && _connect?.WillTopic is { } willTopic && TopicMatcher.IsValidTopicName(willTopic))
            {
                _server.Broker.Publish(
                    new MessageEnvelope(willTopic, _connect.WillPayload ?? [], DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
                    _connect.WillRetain);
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
            _server.Unregister(Id);
        }
    }

    /// <summary>Live push from the broker. Slow consumers whose queue is full are disconnected.</summary>
    public void OnPublished(MessageEnvelope message)
    {
        byte qos = 0;
        var matched = false;
        lock (_subscriptionGate)
        {
            foreach (var (filter, granted) in _subscriptions)
            {
                if (TopicMatcher.Matches(filter, message.Topic))
                {
                    matched = true;
                    qos = Math.Max(qos, granted);
                }
            }
        }

        if (!matched)
        {
            return;
        }

        var packetId = qos > 0 ? NextPacketId() : (ushort)0;
        var bytes = MqttCodec.BuildPublish(message.Topic, message.Payload.Span, qos, retain: false, duplicate: false, packetId);
        if (!_outbound.Writer.TryWrite(bytes))
        {
            Close();
        }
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
                if (_pendingQos2.Remove(packetId, out var pending))
                {
                    PublishToBroker(pending);
                }

                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.PubComp, packetId), cancellationToken).ConfigureAwait(false);
                break;
            }

            case MqttCodec.Subscribe:
                await HandleSubscribeAsync(packet, cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.Unsubscribe:
            {
                var (packetId, filters) = MqttCodec.ParseUnsubscribe(packet.Body);
                lock (_subscriptionGate)
                {
                    foreach (var filter in filters)
                    {
                        _subscriptions.Remove(filter);
                    }
                }

                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.UnsubAck, packetId), cancellationToken).ConfigureAwait(false);
                break;
            }

            case MqttCodec.PingReq:
                await EnqueueAsync(MqttCodec.BuildPingResp(), cancellationToken).ConfigureAwait(false);
                break;

            case MqttCodec.PubAck:
            case MqttCodec.PubRec:
            case MqttCodec.PubComp:
                // Acknowledgements for our outbound packets. Outbound QoS 2 is not used, and QoS 1 is not retransmitted.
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
                // Store until PUBREL so that a retransmitted PUBLISH is not appended twice.
                _pendingQos2.TryAdd(publish.PacketId!.Value, publish);
                await EnqueueAsync(MqttCodec.PacketIdOnly(MqttCodec.PubRec, publish.PacketId.Value), cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    private void PublishToBroker(PublishPacket publish)
    {
        var acl = _server.Options.Acl;
        if (acl is not null && !acl.IsAllowed(_connect?.Username, Macbeth.Core.Security.AclAction.Publish, publish.Topic))
        {
            return;
        }

        var envelope = new MessageEnvelope(publish.Topic, publish.Payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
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

            // Outbound QoS is capped at 1 (see MqttServer remarks).
            var granted = (byte)Math.Min(request.RequestedQos, (byte)1);
            codes[i] = granted;
            lock (_subscriptionGate)
            {
                _subscriptions[request.Filter] = granted;
            }

            retainedToSend.Add((request.Filter, granted));
        }

        await EnqueueAsync(MqttCodec.BuildSubAck(packetId, codes), cancellationToken).ConfigureAwait(false);

        foreach (var (filter, granted) in retainedToSend)
        {
            foreach (var retained in _server.Broker.GetRetained(filter))
            {
                var bytes = MqttCodec.BuildPublish(
                    retained.Topic,
                    retained.Payload.Span,
                    granted,
                    retain: true,
                    duplicate: false,
                    granted > 0 ? NextPacketId() : (ushort)0);
                await EnqueueAsync(bytes, cancellationToken).ConfigureAwait(false);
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

    private ushort NextPacketId()
    {
        while (true)
        {
            var next = Interlocked.Increment(ref _packetId);
            var wrapped = (ushort)((next - 1) % 65535 + 1);
            return wrapped;
        }
    }
}
