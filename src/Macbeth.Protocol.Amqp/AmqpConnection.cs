using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Macbeth.Core.Security;
using Macbeth.Delivery;

namespace Macbeth.Protocol.Amqp;

/// <summary>
/// One client. A task reads frames; this one handles them and delivers to the consumers, so all state has one owner.
/// </summary>
internal sealed class AmqpConnection(AmqpServer server, Stream stream)
{
    private const int FrameMax = 128 * 1024;
    private const int ChannelMax = 2047;
    private const int HeartbeatSeconds = 60;
    private const int Batch = 64;
    private static readonly TimeSpan NoExpiry = TimeSpan.FromDays(3650);

    private sealed class Consumer
    {
        public required string Tag;
        public required string Queue;
        public required bool NoAck;
        public int Unacked;
    }

    private sealed record Unacked(string Queue, string Token, Consumer? Consumer);

    private sealed class Publishing
    {
        public required string Exchange;
        public required string RoutingKey;
        public required bool Mandatory;
        public byte[]? Properties;
        public ulong Size;
        public MemoryStream Body = new();
    }

    private sealed class Channel
    {
        public readonly Dictionary<string, Consumer> Consumers = new(StringComparer.Ordinal);
        public readonly SortedDictionary<ulong, Unacked> Unacked = [];
        public ulong DeliveryTag;
        public ulong PublishTag;
        public int Prefetch;
        public bool Confirm;
        public bool Closing;
        public Publishing? Publishing;
        public string LastQueue = string.Empty;
    }

    private readonly Dictionary<ushort, Channel> _channels = [];
    private readonly HashSet<string> _autoDelete = new(StringComparer.Ordinal);
    private readonly MemoryStream _out = new();
    private MacbethBroker Broker => server.Broker;
    private bool _closing;
    private int _turn;

    // ---- the wire ----

    private async Task<bool> FillAsync(byte[] buffer, CancellationToken ct)
    {
        var got = 0;
        while (got < buffer.Length)
        {
            var n = await stream.ReadAsync(buffer.AsMemory(got), ct).ConfigureAwait(false);
            if (n == 0) return false;
            got += n;
        }

        return true;
    }

    private async Task<Frame?> ReadFrameAsync(CancellationToken ct)
    {
        var head = new byte[7];
        if (!await FillAsync(head, ct).ConfigureAwait(false)) return null;
        var size = BinaryPrimitives.ReadUInt32BigEndian(head.AsSpan(3));
        if (size > FrameMax - 8) throw AmqpException.Syntax("frame too large");
        var body = new byte[size + 1];
        if (!await FillAsync(body, ct).ConfigureAwait(false)) return null;
        if (body[^1] != Frame.End) throw AmqpException.Syntax("missing frame end");
        return new Frame(head[0], BinaryPrimitives.ReadUInt16BigEndian(head.AsSpan(1)), body[..^1]);
    }

    private void Send(byte type, ushort channel, ReadOnlySpan<byte> payload)
    {
        _out.Write(new WireWriter().Octet(type).Short(channel).LongString(payload).Octet(Frame.End).ToArray());
    }

    private void Send(ushort channel, WireWriter method) => Send(Frame.Method, channel, method.ToArray());

    private void SendContent(ushort channel, Content content)
    {
        Send(Frame.Header, channel, new WireWriter().Short(60).Short(0).LongLong((ulong)content.Body.Length).Bytes(content.Properties).ToArray());
        for (var at = 0; at < content.Body.Length; at += FrameMax - 8)
        {
            Send(Frame.Body, channel, content.Body.AsSpan(at, Math.Min(FrameMax - 8, content.Body.Length - at)));
        }
    }

    private async Task FlushAsync(CancellationToken ct)
    {
        if (_out.Length == 0) return;
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(TimeSpan.FromSeconds(30)); // a client that does not read is dropped
        await stream.WriteAsync(_out.GetBuffer().AsMemory(0, (int)_out.Length), limit.Token).ConfigureAwait(false);
        _out.SetLength(0);
    }

    // ---- opening ----

    private async Task<WireReader> ExpectAsync(ushort classId, ushort methodId, CancellationToken ct)
    {
        while (true)
        {
            var frame = await ReadFrameAsync(ct).ConfigureAwait(false) ?? throw new IOException("closed");
            if (frame.Type == Frame.Heartbeat) continue;
            var reader = new WireReader(frame.Payload);
            if (frame.Type != Frame.Method || frame.Channel != 0 || reader.Short() != classId || reader.Short() != methodId)
            {
                throw new AmqpException(503, "COMMAND_INVALID", closesConnection: true);
            }

            return reader;
        }
    }

    private async Task<bool> OpenAsync(CancellationToken ct)
    {
        var header = new byte[8];
        if (!await FillAsync(header, ct).ConfigureAwait(false)) return false;
        if (!header.AsSpan().SequenceEqual("AMQP\0\0\t\u0001"u8))
        {
            await stream.WriteAsync("AMQP\0\0\t\u0001"u8.ToArray(), ct).ConfigureAwait(false);
            return false;
        }

        var capabilities = new Dictionary<string, object>
        {
            ["publisher_confirms"] = true,
            ["basic.nack"] = true,
            ["consumer_cancel_notify"] = true,
            ["exchange_exchange_bindings"] = true,
            ["authentication_failure_close"] = true,
        };
        Send(0, WireWriter.Method(10, 10).Octet(0).Octet(9)
            .Table(new Dictionary<string, object> { ["product"] = "MACBETH", ["capabilities"] = capabilities })
            .LongString("PLAIN"u8).LongString("en_US"u8));
        await FlushAsync(ct).ConfigureAwait(false);

        var start = await ExpectAsync(10, 11, ct).ConfigureAwait(false);
        start.Table();
        var mechanism = start.ShortString();
        var response = Encoding.UTF8.GetString(start.LongBytes()).Split('\0');
        var users = server.Options.Users;
        if (mechanism != "PLAIN" || (users.Count > 0
            && !(response is [_, var user, var password] && users.TryGetValue(user, out var hash) && PasswordHasher.Verify(password, hash))))
        {
            Send(0, WireWriter.Method(10, 50).Short(403).ShortString("ACCESS_REFUSED - login was refused").Short(0).Short(0));
            await FlushAsync(ct).ConfigureAwait(false);
            return false;
        }

        Send(0, WireWriter.Method(10, 30).Short(ChannelMax).Long(FrameMax).Short(HeartbeatSeconds));
        await FlushAsync(ct).ConfigureAwait(false);
        await ExpectAsync(10, 31, ct).ConfigureAwait(false);
        await ExpectAsync(10, 40, ct).ConfigureAwait(false);
        Send(0, WireWriter.Method(10, 41).ShortString(string.Empty));
        await FlushAsync(ct).ConfigureAwait(false);
        return true;
    }

    // ---- the loop ----

    public async Task RunAsync(CancellationToken ct)
    {
        using (var opening = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            opening.CancelAfter(TimeSpan.FromSeconds(10));
            if (!await OpenAsync(opening.Token).ConfigureAwait(false)) return;
        }

        var frames = System.Threading.Channels.Channel.CreateBounded<Frame>(256);
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var reader = Task.Run(async () =>
        {
            try
            {
                while (true)
                {
                    using var silence = CancellationTokenSource.CreateLinkedTokenSource(reading.Token);
                    silence.CancelAfter(TimeSpan.FromSeconds(HeartbeatSeconds * 3));
                    if (await ReadFrameAsync(silence.Token).ConfigureAwait(false) is not { } frame) break;
                    await frames.Writer.WriteAsync(frame, reading.Token).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or OperationCanceledException or AmqpException or ObjectDisposedException)
            {
            }
            finally
            {
                frames.Writer.TryComplete();
            }
        }, CancellationToken.None);

        try
        {
            var lastSent = Environment.TickCount64;
            while (!ct.IsCancellationRequested)
            {
                var busy = false;
                for (var i = 0; i < 100 && frames.Reader.TryRead(out var frame); i++)
                {
                    busy = true;
                    if (!Handle(frame)) return;
                }

                if (!_closing) busy |= Dispatch();
                if (_out.Length > 0) lastSent = Environment.TickCount64;
                else if (Environment.TickCount64 - lastSent > HeartbeatSeconds * 500)
                {
                    Send(Frame.Heartbeat, 0, []);
                    lastSent = Environment.TickCount64;
                }

                await FlushAsync(ct).ConfigureAwait(false);
                if (frames.Reader.Completion.IsCompleted && !frames.Reader.TryPeek(out _)) return;
                if (busy) continue;

                // With consumers, look at the queues again shortly; otherwise wait for the client.
                using var nap = CancellationTokenSource.CreateLinkedTokenSource(ct);
                nap.CancelAfter(_channels.Values.Any(c => c.Consumers.Count > 0) ? 5 : 1000);
                try
                {
                    await frames.Reader.WaitToReadAsync(nap.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                }
            }
        }
        finally
        {
            Release();
            try
            {
                await FlushAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or OperationCanceledException)
            {
            }

            await reading.CancelAsync().ConfigureAwait(false);
            await reader.ConfigureAwait(false);
        }
    }

    /// <summary>Everything this connection held goes back.</summary>
    private void Release()
    {
        foreach (var channel in _channels.Values) Close(channel);
        _channels.Clear();
        foreach (var (queue, owner) in server.Owners)
        {
            if (ReferenceEquals(owner, this)) server.DeleteQueue(queue);
        }
    }

    /// <summary>Cancels the consumers of a channel and gives back what it did not acknowledge.</summary>
    private void Close(Channel channel)
    {
        // Latest first: each one goes to the front of the queue.
        foreach (var unacked in channel.Unacked.Reverse()) Broker.GetQueue(unacked.Value.Queue)?.Nack(unacked.Value.Token);
        channel.Unacked.Clear();
        foreach (var consumer in channel.Consumers.Values.ToList()) Cancel(channel, consumer);
    }

    private void Cancel(Channel channel, Consumer consumer)
    {
        channel.Consumers.Remove(consumer.Tag);
        var left = server.Consumers.AddOrUpdate(consumer.Queue, 0, (_, n) => Math.Max(0, n - 1));
        if (left == 0 && _autoDelete.Contains(consumer.Queue)) server.DeleteQueue(consumer.Queue);
    }

    /// <summary>Gives each consumer what its prefetch allows. True when something was delivered.</summary>
    private bool Dispatch()
    {
        var delivered = false;
        var consumers = _channels.Where(c => !c.Value.Closing)
            .SelectMany(c => c.Value.Consumers.Values.Select(consumer => (Number: c.Key, Channel: c.Value, Consumer: consumer))).ToList();
        _turn++;
        for (var i = 0; i < consumers.Count && _out.Length < 1024 * 1024; i++)
        {
            var (number, channel, consumer) = consumers[(i + _turn) % consumers.Count];
            if (Broker.GetQueue(consumer.Queue) is not { } queue)
            {
                Cancel(channel, consumer);
                Send(number, WireWriter.Method(60, 30).ShortString(consumer.Tag).Octet(1));
                continue;
            }

            var room = consumer.NoAck || channel.Prefetch == 0 ? Batch : Math.Min(Batch, channel.Prefetch - consumer.Unacked);
            if (room <= 0) continue;
            if (!queue.HasDue()) continue; // in a cluster each dequeue is written to the replicated log
            foreach (var lease in queue.Dequeue(room, NoExpiry))
            {
                delivered = true;
                var content = Content.Decode(lease.Message.Topic, lease.Message.Payload);
                var tag = ++channel.DeliveryTag;
                Send(number, WireWriter.Method(60, 60).ShortString(consumer.Tag).LongLong(tag)
                    .Octet(lease.Attempt > 1 ? (byte)1 : (byte)0).ShortString(content.Exchange).ShortString(content.RoutingKey));
                SendContent(number, content);
                if (consumer.NoAck) queue.Ack(lease.Token);
                else
                {
                    consumer.Unacked++;
                    channel.Unacked[tag] = new Unacked(consumer.Queue, lease.Token, consumer);
                }
            }
        }

        return delivered;
    }

    /// <summary>False ends the connection.</summary>
    private bool Handle(Frame frame)
    {
        ushort classId = 0, methodId = 0;
        try
        {
            if (frame.Type == Frame.Heartbeat) return true;
            WireReader? method = null;
            if (frame.Type == Frame.Method)
            {
                method = new WireReader(frame.Payload);
                classId = method.Short();
                methodId = method.Short();
            }

            if (frame.Channel == 0)
            {
                if (classId != 10) throw new AmqpException(503, "COMMAND_INVALID", closesConnection: true);
                if (methodId == 50) Send(0, WireWriter.Method(10, 51));
                return methodId is not (50 or 51);
            }

            if (_closing) return true;
            if (classId == 20 && methodId == 10)
            {
                if (frame.Channel > ChannelMax || !_channels.TryAdd(frame.Channel, new Channel())) throw new AmqpException(504, "CHANNEL_ERROR", closesConnection: true);
                Send(frame.Channel, WireWriter.Method(20, 11).LongString([]));
                return true;
            }

            if (!_channels.TryGetValue(frame.Channel, out var channel)) throw new AmqpException(504, "CHANNEL_ERROR - channel is not open", closesConnection: true);
            if (channel.Closing)
            {
                if (classId == 20 && methodId == 41) _channels.Remove(frame.Channel);
                else if (classId == 20 && methodId == 40) Send(frame.Channel, WireWriter.Method(20, 41));
                return true;
            }

            if (method is null) OnContent(frame, channel);
            else
            {
                if (channel.Publishing is not null) throw new AmqpException(505, "UNEXPECTED_FRAME", closesConnection: true);
                Method(frame.Channel, channel, classId, methodId, method);
            }

            return true;
        }
        catch (Exception ex) when (ex is AmqpException or ArgumentException or KeyNotFoundException or NotSupportedException or InvalidOperationException)
        {
            var error = ex as AmqpException ?? AmqpException.Precondition(ex.Message.ReplaceLineEndings(" "));
            if (error.ClosesConnection || frame.Channel == 0 || !_channels.TryGetValue(frame.Channel, out var channel))
            {
                _closing = true;
                Send(0, WireWriter.Method(10, 50).Short(error.Code).ShortString(error.Message).Short(classId).Short(methodId));
            }
            else
            {
                Close(channel);
                channel.Closing = true;
                Send(frame.Channel, WireWriter.Method(20, 40).Short(error.Code).ShortString(error.Message).Short(classId).Short(methodId));
            }

            return true;
        }
    }

    private void OnContent(Frame frame, Channel channel)
    {
        var publishing = channel.Publishing ?? throw new AmqpException(505, "UNEXPECTED_FRAME", closesConnection: true);
        if (frame.Type == Frame.Header && publishing.Properties is null)
        {
            var header = new WireReader(frame.Payload);
            header.Short();
            header.Short();
            publishing.Size = header.LongLong();
            if (publishing.Size > (ulong)server.MaxMessageBytes) throw new AmqpException(311, "CONTENT_TOO_LARGE");
            publishing.Properties = frame.Payload[header.Position..];
        }
        else if (frame.Type == Frame.Body && publishing.Properties is not null && (ulong)(publishing.Body.Length + frame.Payload.Length) <= publishing.Size)
        {
            publishing.Body.Write(frame.Payload);
        }
        else throw new AmqpException(505, "UNEXPECTED_FRAME", closesConnection: true);

        if ((ulong)publishing.Body.Length < publishing.Size) return;
        channel.Publishing = null;
        Publish(frame.Channel, channel, publishing);
    }

    private void Publish(ushort number, Channel channel, Publishing publishing)
    {
        var properties = Properties.Read(publishing.Properties!);
        if (properties.Expiration is not null) throw AmqpException.NotImplemented("per-message expiration: use x-message-ttl on the queue");
        var tag = channel.Confirm ? ++channel.PublishTag : 0;
        var queues = server.Route(publishing.Exchange, publishing.RoutingKey, properties.Headers);
        var content = new Content(publishing.Exchange, publishing.RoutingKey, publishing.Properties!, publishing.Body.ToArray());
        var taken = server.Deliver(queues, content, properties.Priority, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        if (queues.Count == 0 && publishing.Mandatory)
        {
            Send(number, WireWriter.Method(60, 50).Short(312).ShortString("NO_ROUTE").ShortString(publishing.Exchange).ShortString(publishing.RoutingKey));
            SendContent(number, content);
        }

        if (!channel.Confirm) return;
        Send(number, taken ? WireWriter.Method(60, 80).LongLong(tag).Octet(0) : WireWriter.Method(60, 120).LongLong(tag).Octet(0));
    }

    private string QueueName(Channel channel, string name) => name.Length > 0 ? name : channel.LastQueue;

    private QueueLeaseEngine Queue(string name)
    {
        var queue = Broker.GetQueue(name) ?? throw AmqpException.NotFound($"no queue '{name}'");
        if (server.Owners.TryGetValue(name, out var owner) && !ReferenceEquals(owner, this))
        {
            throw new AmqpException(405, $"RESOURCE_LOCKED - queue '{name}' is exclusive to another connection");
        }

        return queue;
    }

    private int Ready(QueueLeaseEngine queue)
    {
        queue.CatchUp();
        return queue.Stats().Ready;
    }

    private void Method(ushort number, Channel channel, ushort classId, ushort methodId, WireReader m)
    {
        void Ok(ushort method) => Send(number, WireWriter.Method(classId, method));
        switch (classId, methodId)
        {
            case (20, 20): // channel.flow
                Send(number, WireWriter.Method(20, 21).Octet(m.Octet()));
                break;
            case (20, 40): // channel.close
                Close(channel);
                _channels.Remove(number);
                Ok(41);
                break;
            case (40, 10):
                DeclareExchange(number, m);
                break;
            case (40, 20): // exchange.delete
            {
                m.Short();
                var name = m.ShortString();
                var bits = m.Octet();
                if (name.Length == 0 || name.StartsWith("amq.", StringComparison.Ordinal)) throw AmqpException.Refused("the exchange is built in");
                if ((bits & 1) != 0 && Broker.Exchanges.Bindings(name).Count > 0) throw AmqpException.Precondition("the exchange is in use");
                Broker.DeleteExchange(name);
                if ((bits & 2) == 0) Ok(21);
                break;
            }

            case (40, 30) or (40, 40): // exchange.bind / unbind
            {
                m.Short();
                var destination = m.ShortString();
                var source = m.ShortString();
                var key = m.ShortString();
                var noWait = (m.Octet() & 1) != 0;
                var arguments = m.Table();
                Binding(source, ExchangeRegistry.ExchangePrefix + destination, key, arguments, bind: methodId == 30);
                if (!noWait) Ok(methodId == 30 ? (ushort)31 : (ushort)51);
                break;
            }

            case (50, 10):
                DeclareQueue(number, channel, m);
                break;
            case (50, 20): // queue.bind
            {
                m.Short();
                var queue = QueueName(channel, m.ShortString());
                var exchange = m.ShortString();
                var key = m.ShortString();
                var noWait = (m.Octet() & 1) != 0;
                var arguments = m.Table();
                Queue(queue);
                Binding(exchange, queue, key, arguments, bind: true);
                if (!noWait) Ok(21);
                break;
            }

            case (50, 50): // queue.unbind
            {
                m.Short();
                var queue = QueueName(channel, m.ShortString());
                var exchange = m.ShortString();
                var key = m.ShortString();
                Queue(queue);
                Binding(exchange, queue, key, m.Table(), bind: false);
                Ok(51);
                break;
            }

            case (50, 30): // queue.purge
            {
                m.Short();
                var queue = Queue(QueueName(channel, m.ShortString()));
                var noWait = (m.Octet() & 1) != 0;
                var gone = queue.Purge();
                if (!noWait) Send(number, WireWriter.Method(50, 31).Long((uint)gone));
                break;
            }

            case (50, 40): // queue.delete
            {
                m.Short();
                var name = QueueName(channel, m.ShortString());
                var bits = m.Octet();
                var count = 0;
                if (Broker.GetQueue(name) is not null)
                {
                    var queue = Queue(name);
                    count = Ready(queue);
                    if ((bits & 1) != 0 && server.Consumers.GetValueOrDefault(name) > 0) throw AmqpException.Precondition("the queue has consumers");
                    if ((bits & 2) != 0 && count > 0) throw AmqpException.Precondition("the queue is not empty");
                    server.DeleteQueue(name);
                }

                if ((bits & 4) == 0) Send(number, WireWriter.Method(50, 41).Long((uint)count));
                break;
            }

            case (60, 10): // basic.qos: the prefetch of each consumer of the channel
            {
                var size = m.Long();
                var count = m.Short();
                if (size != 0) throw AmqpException.NotImplemented("prefetch by size");
                channel.Prefetch = count;
                Ok(11);
                break;
            }

            case (60, 20):
                Consume(number, channel, m);
                break;
            case (60, 30): // basic.cancel
            {
                var tag = m.ShortString();
                var noWait = (m.Octet() & 1) != 0;
                if (channel.Consumers.TryGetValue(tag, out var consumer)) Cancel(channel, consumer);
                if (!noWait) Send(number, WireWriter.Method(60, 31).ShortString(tag));
                break;
            }

            case (60, 40): // basic.publish
            {
                m.Short();
                var exchange = m.ShortString();
                var key = m.ShortString();
                var bits = m.Octet();
                if ((bits & 2) != 0) throw AmqpException.NotImplemented("immediate");
                if (exchange.Length > 0 && Broker.Exchanges.TypeOf(exchange) is null) throw AmqpException.NotFound($"no exchange '{exchange}'");
                channel.Publishing = new Publishing { Exchange = exchange, RoutingKey = key, Mandatory = (bits & 1) != 0 };
                break;
            }

            case (60, 70): // basic.get
            {
                m.Short();
                var name = QueueName(channel, m.ShortString());
                var noAck = (m.Octet() & 1) != 0;
                var queue = Queue(name);
                var leases = queue.HasDue() ? queue.Dequeue(1, NoExpiry) : [];
                if (leases.Count == 0)
                {
                    Send(number, WireWriter.Method(60, 72).ShortString(string.Empty));
                    break;
                }

                var lease = leases[0];
                var content = Content.Decode(lease.Message.Topic, lease.Message.Payload);
                var tag = ++channel.DeliveryTag;
                Send(number, WireWriter.Method(60, 71).LongLong(tag).Octet(lease.Attempt > 1 ? (byte)1 : (byte)0)
                    .ShortString(content.Exchange).ShortString(content.RoutingKey).Long((uint)Ready(queue)));
                SendContent(number, content);
                if (noAck) queue.Ack(lease.Token);
                else channel.Unacked[tag] = new Unacked(name, lease.Token, null);
                break;
            }

            case (60, 80): // basic.ack
            {
                var tag = m.LongLong();
                Settle(channel, tag, (m.Octet() & 1) != 0, (queue, token) => queue.Ack(token));
                break;
            }

            case (60, 90): // basic.reject
            {
                var tag = m.LongLong();
                var requeue = (m.Octet() & 1) != 0;
                Settle(channel, tag, false, requeue ? (queue, token) => queue.Nack(token) : (queue, token) => queue.Reject(token));
                break;
            }

            case (60, 120): // basic.nack
            {
                var tag = m.LongLong();
                var bits = m.Octet();
                Settle(channel, tag, (bits & 1) != 0, (bits & 2) != 0 ? (queue, token) => queue.Nack(token) : (queue, token) => queue.Reject(token));
                break;
            }

            case (60, 100) or (60, 110): // basic.recover
            {
                if ((m.Octet() & 1) == 0) throw AmqpException.NotImplemented("recover without requeue");
                Settle(channel, 0, true, (queue, token) => queue.Nack(token));
                if (methodId == 110) Ok(111);
                break;
            }

            case (85, 10): // confirm.select
            {
                channel.Confirm = true;
                if ((m.Octet() & 1) == 0) Ok(11);
                break;
            }

            default:
                throw AmqpException.NotImplemented($"method {classId}.{methodId}");
        }
    }

    /// <summary>Settles one delivery, or all up to it; tag 0 with multiple means all.</summary>
    private void Settle(Channel channel, ulong tag, bool multiple, Action<QueueLeaseEngine, string> settle)
    {
        List<ulong> tags;
        if (!multiple)
        {
            if (!channel.Unacked.ContainsKey(tag)) throw AmqpException.Precondition($"unknown delivery tag {tag}");
            tags = [tag];
        }
        else tags = [.. channel.Unacked.Keys.Where(t => tag == 0 || t <= tag).Reverse()];

        foreach (var t in tags)
        {
            var unacked = channel.Unacked[t];
            channel.Unacked.Remove(t);
            if (unacked.Consumer is { } consumer) consumer.Unacked--;
            if (Broker.GetQueue(unacked.Queue) is { } queue) settle(queue, unacked.Token);
        }
    }

    private void Consume(ushort number, Channel channel, WireReader m)
    {
        m.Short();
        var name = QueueName(channel, m.ShortString());
        var tag = m.ShortString();
        var bits = m.Octet();
        var queue = Queue(name);
        if (tag.Length == 0) tag = "amq.ctag-" + Guid.NewGuid().ToString("N");
        if (channel.Consumers.ContainsKey(tag)) throw new AmqpException(530, "NOT_ALLOWED - consumer tag in use", closesConnection: true);
        if ((bits & 4) != 0 && server.Consumers.GetValueOrDefault(name) > 0) throw AmqpException.Refused("the queue has consumers");
        channel.Consumers[tag] = new Consumer { Tag = tag, Queue = queue.Name, NoAck = (bits & 2) != 0 };
        server.Consumers.AddOrUpdate(name, 1, (_, n) => n + 1);
        if ((bits & 8) == 0) Send(number, WireWriter.Method(60, 21).ShortString(tag));
    }

    private void Binding(string exchange, string destination, string key, Dictionary<string, object?> arguments, bool bind)
    {
        if (exchange.Length == 0) throw AmqpException.Refused("the default exchange has no bindings of its own");
        var type = Broker.Exchanges.TypeOf(exchange) ?? throw AmqpException.NotFound($"no exchange '{exchange}'");
        var pattern = key;
        if (type == ExchangeType.Headers)
        {
            var mode = arguments.GetValueOrDefault("x-match") as string ?? "all";
            var pairs = arguments.Where(a => !a.Key.StartsWith("x-", StringComparison.Ordinal))
                .Select(a => AmqpServer.Header(a.Key, a.Value) ?? throw AmqpException.Precondition("header values with spaces, ',' or '=' are not supported"))
                .Order(StringComparer.Ordinal).ToList();
            if (mode is not ("all" or "any") || pairs.Count == 0) throw AmqpException.Precondition("x-match is all or any, with at least one header");
            pattern = mode + "," + string.Join(',', pairs);
        }

        if (bind) Broker.Bind(exchange, destination, pattern);
        else Broker.Unbind(exchange, destination, pattern);
    }

    private void DeclareExchange(ushort number, WireReader m)
    {
        m.Short();
        var name = m.ShortString();
        var kind = m.ShortString();
        var bits = m.Octet();
        m.Table();
        var existing = name.Length == 0 ? ExchangeType.Direct : Broker.Exchanges.TypeOf(name);
        if ((bits & 1) != 0) // passive
        {
            if (existing is null) throw AmqpException.NotFound($"no exchange '{name}'");
        }
        else
        {
            var type = kind switch
            {
                "direct" => ExchangeType.Direct,
                "fanout" => ExchangeType.Fanout,
                "topic" => ExchangeType.Words,
                "headers" => ExchangeType.Headers,
                _ => throw new AmqpException(503, $"COMMAND_INVALID - unknown exchange type '{kind}'", closesConnection: true),
            };
            if (name.Length == 0) throw AmqpException.Refused("the default exchange is built in");
            if (existing is { } other && other != type) throw AmqpException.Precondition($"exchange '{name}' has another type");
            if (existing is null)
            {
                if (name.StartsWith("amq.", StringComparison.Ordinal)) throw AmqpException.Refused("names starting with 'amq.' are reserved");
                Broker.DeclareExchange(name, type);
            }
        }

        if ((bits & 16) == 0) Send(number, WireWriter.Method(40, 11));
    }

    private void DeclareQueue(ushort number, Channel channel, WireReader m)
    {
        m.Short();
        var name = m.ShortString();
        var bits = m.Octet();
        var arguments = m.Table();
        bool passive = (bits & 1) != 0, exclusive = (bits & 4) != 0, autoDelete = (bits & 8) != 0, noWait = (bits & 16) != 0;
        if (name.Length == 0)
        {
            if (passive) name = channel.LastQueue;
            else name = "amq.gen-" + Guid.NewGuid().ToString("N")[..24];
        }

        if (!passive)
        {
            var (options, settings) = Declaration(arguments);
            if (Broker.GetQueue(name) is null)
            {
                if (name.Length > 64 || !name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.'))
                {
                    throw AmqpException.Precondition("queue names are 1-64 letters, digits, '-', '_' or '.'");
                }

                var kept = settings with { Temporary = exclusive || autoDelete };
                Broker.CreateQueue(name, [new RoutingRule(ExchangeType.Direct, string.Empty)], options with { ClientData = kept.ToString() });
                if (exclusive) server.Owners[name] = this;
                if (autoDelete) _autoDelete.Add(name);
            }
            else if (server.Settings(name) is { } existing ? existing.Arguments != settings.Arguments : arguments.Count > 0)
            {
                throw AmqpException.Precondition($"queue '{name}' exists with other arguments");
            }
        }

        var queue = Queue(name);
        channel.LastQueue = name;
        if (!noWait) Send(number, WireWriter.Method(50, 11).ShortString(name).Long((uint)Ready(queue)).Long((uint)server.Consumers.GetValueOrDefault(name)));
    }

    /// <summary>The queue options of the <c>x-</c> arguments. What cannot be honoured is refused.</summary>
    private static (QueueOptions, QueueSettings) Declaration(Dictionary<string, object?> arguments)
    {
        long? Number(string key) => arguments.GetValueOrDefault(key) switch
        {
            null => null,
            long n when n >= 0 => n,
            _ => throw AmqpException.Precondition($"{key} takes a number of 0 or more"),
        };
        string? Text(string key) => arguments.GetValueOrDefault(key) switch
        {
            null => null,
            string s => s,
            _ => throw AmqpException.Precondition($"{key} takes a string"),
        };
        foreach (var key in new[] { "x-expires", "x-single-active-consumer", "x-max-length-bytes" })
        {
            if (arguments.ContainsKey(key)) throw AmqpException.Precondition($"{key} is not supported");
        }

        var overflow = Text("x-overflow") ?? "drop-head";
        if (overflow is not ("drop-head" or "reject-publish")) throw AmqpException.Precondition("x-overflow is drop-head or reject-publish");
        var (ttl, maxLength, limit) = (Number("x-message-ttl"), Number("x-max-length"), Number("x-delivery-limit"));
        if (ttl > 315_360_000_000 || maxLength > int.MaxValue) throw AmqpException.Precondition("argument too large");
        if (maxLength == 0) throw AmqpException.Precondition("x-max-length is at least 1");
        var reject = overflow == "reject-publish";
        var options = new QueueOptions
        {
            // Like a classic queue: given back as often as the consumer likes, unless a delivery limit is set.
            MaxDeliveries = limit is { } n ? (int)Math.Min(n + 1, int.MaxValue) : int.MaxValue,
            MessageTtl = ttl is { } ms ? TimeSpan.FromMilliseconds(ms) : null,
            MaxLength = reject ? null : (int?)maxLength,
            FromNow = true,
        };
        var fingerprint = string.Join(';', new[] { "x-message-ttl", "x-max-length", "x-delivery-limit", "x-overflow", "x-dead-letter-exchange", "x-dead-letter-routing-key" }
            .Where(arguments.ContainsKey).Select(k => k + "=" + Convert.ToString(arguments[k], CultureInfo.InvariantCulture)));
        return (options, new QueueSettings(fingerprint, Text("x-dead-letter-exchange"), Text("x-dead-letter-routing-key"), reject ? maxLength : null));
    }
}
