using System.Threading.Channels;
using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Text;

namespace Macbeth.Protocol.Mqtt;

public sealed record MqttWill(string Topic, byte[] Payload, byte Qos = 0, bool Retain = false);

public sealed record ReceivedMessage(string Topic, byte[] Payload, byte Qos, bool Retain);

/// <summary>
/// Minimal MQTT 3.1.1 client SDK for .NET applications talking to MACBETH (or any MQTT 3.1.1 broker).
/// Supports CONNECT with will and credentials, PUBLISH at QoS 0/1/2, SUBSCRIBE/UNSUBSCRIBE, keep-alive and a
/// receive channel for inbound messages.
/// </summary>
public sealed class MqttClient : IAsyncDisposable
{
    private readonly Channel<ReceivedMessage> _messages = Channel.CreateUnbounded<ReceivedMessage>(new UnboundedChannelOptions { SingleReader = false });
    private readonly ConcurrentDictionary<int, TaskCompletionSource<byte>> _pending = new();
    private readonly HashSet<ushort> _inboundQos2 = new();
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly CancellationTokenSource _cts = new();
    private TcpClient? _tcp;
    private Stream? _stream;
    private Task? _receiveLoop;
    private Task? _pingLoop;
    private int _packetId;
    private int _disposed;

    /// <summary>Inbound messages, in arrival order.</summary>
    public ChannelReader<ReceivedMessage> Messages => _messages.Reader;

    public bool IsConnected => _tcp?.Connected == true && _disposed == 0;

    /// <summary>True when the broker kept a persistent session for this client id (CONNACK session present flag).</summary>
    public bool SessionPresent { get; private set; }

    public async Task ConnectAsync(
        string host,
        int port,
        string clientId,
        string? username = null,
        string? password = null,
        ushort keepAliveSeconds = 30,
        MqttWill? will = null,
        bool useTls = false,
        System.Security.Cryptography.X509Certificates.X509Certificate2? clientCertificate = null,
        System.Net.Security.RemoteCertificateValidationCallback? serverCertificateValidation = null,
        bool cleanSession = true,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        if (_tcp is not null)
        {
            throw new InvalidOperationException("The client is already connected.");
        }

        _tcp = new TcpClient { NoDelay = true };
        await _tcp.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);
        _stream = _tcp.GetStream();
        if (useTls)
        {
            var tls = new System.Net.Security.SslStream(_stream, leaveInnerStreamOpen: false, serverCertificateValidation);
            var collection = new System.Security.Cryptography.X509Certificates.X509CertificateCollection();
            if (clientCertificate is not null)
            {
                collection.Add(clientCertificate);
            }

            await tls.AuthenticateAsClientAsync(new System.Net.Security.SslClientAuthenticationOptions
            {
                TargetHost = host,
                ClientCertificates = collection,
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.Tls13 | System.Security.Authentication.SslProtocols.Tls12,
            }, cancellationToken).ConfigureAwait(false);
            _stream = tls;
        }

        await WriteAsync(BuildConnect(clientId, username, password, keepAliveSeconds, will, cleanSession), cancellationToken).ConfigureAwait(false);

        var ack = await MqttCodec.ReadPacketAsync(_stream, 1024, cancellationToken).ConfigureAwait(false);
        if (ack.Type != MqttCodec.ConnAck || ack.Body.Length != 2)
        {
            throw new MqttProtocolException("Expected CONNACK.");
        }

        if (ack.Body[1] != 0)
        {
            throw new MqttProtocolException($"Connection refused by broker, return code {ack.Body[1]}.");
        }

        SessionPresent = (ack.Body[0] & 0x01) != 0;

        _receiveLoop = Task.Run(() => ReceiveLoopAsync(_cts.Token));
        if (keepAliveSeconds > 0)
        {
            _pingLoop = Task.Run(() => PingLoopAsync(TimeSpan.FromSeconds(keepAliveSeconds / 2.0), _cts.Token));
        }
    }

    /// <summary>Publishes a message. QoS 1 waits for PUBACK; QoS 2 completes the PUBREC/PUBREL/PUBCOMP exchange.</summary>
    public async Task PublishAsync(string topic, ReadOnlyMemory<byte> payload, byte qos = 0, bool retain = false, CancellationToken cancellationToken = default)
    {
        if (!Macbeth.Core.TopicMatcher.IsValidTopicName(topic))
        {
            throw new ArgumentException("Topic must be a concrete topic name.", nameof(topic));
        }

        if (qos == 0)
        {
            await WriteAsync(MqttCodec.BuildPublish(topic, payload.Span, 0, retain, false, 0), cancellationToken).ConfigureAwait(false);
            return;
        }

        var packetId = NextPacketId();
        if (qos == 1)
        {
            var ack = Expect(MqttCodec.PubAck, packetId, cancellationToken);
            await WriteAsync(MqttCodec.BuildPublish(topic, payload.Span, 1, retain, false, packetId), cancellationToken).ConfigureAwait(false);
            await ack.ConfigureAwait(false);
            return;
        }

        var rec = Expect(MqttCodec.PubRec, packetId, cancellationToken);
        await WriteAsync(MqttCodec.BuildPublish(topic, payload.Span, 2, retain, false, packetId), cancellationToken).ConfigureAwait(false);
        await rec.ConfigureAwait(false);

        var comp = Expect(MqttCodec.PubComp, packetId, cancellationToken);
        await WriteAsync(MqttCodec.PacketIdOnly(MqttCodec.PubRel, packetId, flags: 0x02), cancellationToken).ConfigureAwait(false);
        await comp.ConfigureAwait(false);
    }

    /// <summary>Subscribes to a filter and returns the granted QoS. Throws when the broker rejects the filter.</summary>
    public async Task<byte> SubscribeAsync(string filter, byte qos = 0, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        var packetId = NextPacketId();
        var ack = Expect(MqttCodec.SubAck, packetId, cancellationToken);

        var filterBytes = Encoding.UTF8.GetBytes(filter);
        var body = new byte[2 + 2 + filterBytes.Length + 1];
        body[0] = (byte)(packetId >> 8);
        body[1] = (byte)packetId;
        body[2] = (byte)(filterBytes.Length >> 8);
        body[3] = (byte)filterBytes.Length;
        filterBytes.CopyTo(body, 4);
        body[^1] = qos;
        await WriteAsync(MqttCodec.Frame(MqttCodec.Subscribe, 0x02, body), cancellationToken).ConfigureAwait(false);

        var granted = await ack.ConfigureAwait(false);
        if (granted == 0x80)
        {
            throw new MqttProtocolException($"Broker rejected subscription '{filter}'.");
        }

        return granted;
    }

    public async Task UnsubscribeAsync(string filter, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        var packetId = NextPacketId();
        var ack = Expect(MqttCodec.UnsubAck, packetId, cancellationToken);

        var filterBytes = Encoding.UTF8.GetBytes(filter);
        var body = new byte[2 + 2 + filterBytes.Length];
        body[0] = (byte)(packetId >> 8);
        body[1] = (byte)packetId;
        body[2] = (byte)(filterBytes.Length >> 8);
        body[3] = (byte)filterBytes.Length;
        filterBytes.CopyTo(body, 4);
        await WriteAsync(MqttCodec.Frame(MqttCodec.Unsubscribe, 0x02, body), cancellationToken).ConfigureAwait(false);
        await ack.ConfigureAwait(false);
    }

    public async Task DisconnectAsync()
    {
        if (_stream is null || _disposed != 0)
        {
            return;
        }

        try
        {
            await WriteAsync(MqttCodec.Frame(MqttCodec.Disconnect, 0, ReadOnlySpan<byte>.Empty), CancellationToken.None).ConfigureAwait(false);
        }
        catch (IOException)
        {
            // the socket may already be closed
        }

        await DisposeAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();
        _messages.Writer.TryComplete();
        _tcp?.Close();

        foreach (var pending in _pending.Values)
        {
            pending.TrySetCanceled();
        }

        if (_receiveLoop is not null)
        {
            try
            {
                await _receiveLoop.ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
            {
                // expected on shutdown
            }
        }

        _writeGate.Dispose();
        _cts.Dispose();
    }

    private Task<byte> Expect(byte ackType, ushort packetId, CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource<byte>(TaskCreationOptions.RunContinuationsAsynchronously);
        var key = (ackType << 16) | packetId;
        _pending[key] = tcs;
        if (cancellationToken.CanBeCanceled)
        {
            cancellationToken.Register(() => tcs.TrySetCanceled(cancellationToken));
        }

        return tcs.Task;
    }

    private async Task ReceiveLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var packet = await MqttCodec.ReadPacketAsync(_stream!, 16 * 1024 * 1024, cancellationToken).ConfigureAwait(false);
                switch (packet.Type)
                {
                    case MqttCodec.Publish:
                        await HandleInboundPublishAsync(packet, cancellationToken).ConfigureAwait(false);
                        break;

                    case MqttCodec.PubRel:
                    {
                        var id = MqttCodec.ReadPacketId(packet.Body);
                        _inboundQos2.Remove(id);
                        await WriteAsync(MqttCodec.PacketIdOnly(MqttCodec.PubComp, id), cancellationToken).ConfigureAwait(false);
                        break;
                    }

                    case MqttCodec.PubAck:
                    case MqttCodec.PubRec:
                    case MqttCodec.PubComp:
                    case MqttCodec.SubAck:
                    case MqttCodec.UnsubAck:
                        Complete(packet);
                        break;

                    case MqttCodec.PingResp:
                        break;
                }
            }
        }
        catch (Exception ex) when (ex is EndOfStreamException or IOException or ObjectDisposedException or MqttProtocolException or OperationCanceledException)
        {
            // connection ended; pending operations are failed below
        }
        finally
        {
            _messages.Writer.TryComplete();
            foreach (var pending in _pending.Values)
            {
                pending.TrySetException(new IOException("The connection to MACBETH was closed."));
            }
        }
    }

    private async Task HandleInboundPublishAsync(RawPacket packet, CancellationToken cancellationToken)
    {
        var publish = MqttCodec.ParsePublish(packet.Flags, packet.Body);
        switch (publish.Qos)
        {
            case 0:
                Deliver(publish);
                break;

            case 1:
                Deliver(publish);
                await WriteAsync(MqttCodec.PacketIdOnly(MqttCodec.PubAck, publish.PacketId!.Value), cancellationToken).ConfigureAwait(false);
                break;

            case 2:
                if (_inboundQos2.Add(publish.PacketId!.Value))
                {
                    Deliver(publish);
                }

                await WriteAsync(MqttCodec.PacketIdOnly(MqttCodec.PubRec, publish.PacketId.Value), cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    private void Deliver(PublishPacket publish) =>
        _messages.Writer.TryWrite(new ReceivedMessage(publish.Topic, publish.Payload, publish.Qos, publish.Retain));

    private void Complete(RawPacket packet)
    {
        var ackType = packet.Type;
        var (packetId, code) = packet.Type == MqttCodec.SubAck
            ? (MqttCodec.ReadPacketId(packet.Body), packet.Body[2])
            : (MqttCodec.ReadPacketId(packet.Body), (byte)0);

        if (_pending.TryRemove((ackType << 16) | packetId, out var tcs))
        {
            tcs.TrySetResult(code);
        }
    }

    private async Task PingLoopAsync(TimeSpan interval, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(interval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                await WriteAsync(MqttCodec.Frame(MqttCodec.PingReq, 0, ReadOnlySpan<byte>.Empty), cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
        {
            // stop pinging when the connection ends
        }
    }

    private async Task WriteAsync(byte[] packet, CancellationToken cancellationToken)
    {
        await _writeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_stream is null)
            {
                throw new InvalidOperationException("The client is not connected.");
            }

            await _stream.WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            await _stream.FlushAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private ushort NextPacketId()
    {
        var next = Interlocked.Increment(ref _packetId);
        return (ushort)((next - 1) % 65535 + 1);
    }

    private static byte[] BuildConnect(string clientId, string? username, string? password, ushort keepAlive, MqttWill? will, bool cleanSession)
    {
        using var body = new MemoryStream();
        WriteString(body, "MQTT");
        body.WriteByte(MqttCodec.ProtocolLevel311);

        byte flags = (byte)(cleanSession ? 0x02 : 0x00); // clean session flag
        if (will is not null)
        {
            flags |= 0x04;
            flags |= (byte)((will.Qos & 0x03) << 3);
            if (will.Retain)
            {
                flags |= 0x20;
            }
        }

        if (username is not null)
        {
            flags |= 0x80;
        }

        if (password is not null)
        {
            flags |= 0x40;
        }

        body.WriteByte(flags);
        body.WriteByte((byte)(keepAlive >> 8));
        body.WriteByte((byte)keepAlive);
        WriteString(body, clientId);

        if (will is not null)
        {
            WriteString(body, will.Topic);
            WriteBytes(body, will.Payload);
        }

        if (username is not null)
        {
            WriteString(body, username);
        }

        if (password is not null)
        {
            WriteBytes(body, Encoding.UTF8.GetBytes(password));
        }

        return MqttCodec.Frame(MqttCodec.Connect, 0, body.ToArray());
    }

    private static void WriteString(Stream stream, string value) => WriteBytes(stream, Encoding.UTF8.GetBytes(value));

    private static void WriteBytes(Stream stream, byte[] value)
    {
        stream.WriteByte((byte)(value.Length >> 8));
        stream.WriteByte((byte)value.Length);
        stream.Write(value, 0, value.Length);
    }
}
