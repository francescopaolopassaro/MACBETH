using System.Collections.Concurrent;
using System.Diagnostics;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Amqp;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using ExchangeType = RabbitMQ.Client.ExchangeType;

namespace Macbeth.Integration.Tests;

/// <summary>The official RabbitMQ client against the AMQP port of each server.</summary>
public sealed class AmqpTests : IAsyncLifetime
{
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-amqp-").FullName;
    private readonly List<Func<Task>> _cleanup = [];
    private static int _rustPort = 19300;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        _cleanup.Reverse();
        foreach (var step in _cleanup) await step();
        Directory.Delete(_root, recursive: true);
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static string Text(ReadOnlyMemory<byte> body) => Encoding.UTF8.GetString(body.Span);

    private static string RustExe => Path.Combine(Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust")),
        "target", "debug", "macbeth-server.exe");

    /// <summary>A running server of one kind on the data of this test; null when the Rust server is not built.</summary>
    private async Task<(int Port, Func<Task> Stop)?> StartAsync(string kind, string? userHash = null, bool tls = false)
    {
        if (kind == "net")
        {
            var broker = new MacbethBroker(Path.Combine(_root, "net"));
            var server = new AmqpServer(broker, new AmqpServerOptions
            {
                Port = 0,
                Certificate = tls ? ServerCertificate() : null,
                Users = userHash is null ? new Dictionary<string, string>() : new Dictionary<string, string> { ["app"] = userHash },
            });
            server.Start();
            var stopped = false;
            async Task Stop()
            {
                if (stopped) return;
                stopped = true;
                await server.DisposeAsync();
                broker.Dispose();
            }

            _cleanup.Add(Stop);
            return (server.LocalPort, Stop);
        }

        if (!File.Exists(RustExe)) return null; // build it first: cargo build -p macbeth-server
        var port = Interlocked.Increment(ref _rustPort);
        var users = string.Empty;
        if (userHash is not null)
        {
            var file = Path.Combine(_root, "users");
            File.WriteAllText(file, "app:" + userHash + "\n");
            users = $" --amqp-users \"{file}\"";
        }

        if (tls) users += $" --amqp-tls-cert \"{RustMqttInteropTests.FixturePath("server.pem")}\" --amqp-tls-key \"{RustMqttInteropTests.FixturePath("server-key.pem")}\"";
        var process = Process.Start(new ProcessStartInfo(RustExe,
            $"--data \"{Path.Combine(_root, "rust")}\" --port {port + 100} --mqtt-port 0 --amqp-port {port}{users}") { UseShellExecute = false, CreateNoWindow = true })!;
        Task Kill()
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
            return Task.CompletedTask;
        }

        _cleanup.Add(Kill);
        return (port, Kill);
    }

    private async Task<IConnection> ConnectAsync(int port, string user = "guest", string password = "guest")
    {
        var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = port, UserName = user, Password = password, AutomaticRecoveryEnabled = false };
        for (var i = 0; ; i++)
        {
            try
            {
                var connection = await factory.CreateConnectionAsync();
                _cleanup.Add(async () => await connection.DisposeAsync());
                return connection;
            }
            catch (BrokerUnreachableException ex) when (i < 50 && ex.InnerException is System.Net.Sockets.SocketException or AggregateException)
            {
                await Task.Delay(100);
            }
        }
    }

    private static Task<IChannel> ChannelAsync(IConnection connection) =>
        connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

    private static async Task<BasicGetResult> GetAsync(IChannel channel, string queue, bool autoAck = true)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            if (await channel.BasicGetAsync(queue, autoAck) is { } got) return got;
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(10), "nothing arrived in " + queue);
            await Task.Delay(20);
        }
    }

    private static async Task<List<string>> DrainAsync(IChannel channel, string queue)
    {
        var all = new List<string>();
        while (await channel.BasicGetAsync(queue, autoAck: true) is { } got) all.Add(Text(got.Body));
        return all;
    }

    private static X509Certificate2 ServerCertificate()
    {
        using var pem = X509Certificate2.CreateFromPemFile(RustMqttInteropTests.FixturePath("server.pem"), RustMqttInteropTests.FixturePath("server-key.pem"));
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Large_messages_over_tls(string kind)
    {
        if (await StartAsync(kind, tls: true) is not { } server) return;
        using var authority = X509CertificateLoader.LoadCertificateFromFile(RustMqttInteropTests.FixturePath("ca.pem"));
        var factory = new ConnectionFactory
        {
            HostName = "127.0.0.1",
            Port = server.Port,
            AutomaticRecoveryEnabled = false,
            Ssl = new SslOption
            {
                Enabled = true,
                ServerName = "localhost",
                CertificateValidationCallback = (_, certificate, _, _) =>
                {
                    using var chain = new X509Chain();
                    chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                    chain.ChainPolicy.CustomTrustStore.Add(authority);
                    chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                    return certificate is X509Certificate2 own && chain.Build(own);
                },
            },
        };
        IConnection connection;
        for (var i = 0; ; i++)
        {
            try
            {
                connection = await factory.CreateConnectionAsync();
                break;
            }
            catch (BrokerUnreachableException) when (i < 50)
            {
                await Task.Delay(100);
            }
        }

        _cleanup.Add(async () => await connection.DisposeAsync());
        var channel = await ChannelAsync(connection);
        await channel.QueueDeclareAsync("big", true, false, false);
        var body = new byte[700_000];
        new Random(7).NextBytes(body);
        await channel.BasicPublishAsync(string.Empty, "big", body);
        await channel.BasicPublishAsync(string.Empty, "big", Array.Empty<byte>());
        Assert.Equal(body, (await GetAsync(channel, "big")).Body.ToArray());
        Assert.Empty((await GetAsync(channel, "big")).Body.ToArray());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Queues_consumers_acknowledgements_and_prefetch(string kind)
    {
        if (await StartAsync(kind) is not { } server) return;
        var connection = await ConnectAsync(server.Port);
        var channel = await ChannelAsync(connection);
        await channel.QueueDeclareAsync("work", durable: true, exclusive: false, autoDelete: false);
        for (var i = 0; i < 5; i++) await channel.BasicPublishAsync(string.Empty, "work", Bytes("job-" + i));
        Assert.Equal(5u, (await channel.QueueDeclarePassiveAsync("work")).MessageCount);

        var got = new BlockingCollection<(string Text, ulong Tag, bool Redelivered)>();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, e) =>
        {
            got.Add((Text(e.Body), e.DeliveryTag, e.Redelivered));
            return Task.CompletedTask;
        };
        await channel.BasicQosAsync(0, 2, global: false);
        var tag = await channel.BasicConsumeAsync("work", autoAck: false, consumer);

        (string Text, ulong Tag, bool Redelivered) Next()
        {
            Assert.True(got.TryTake(out var item, TimeSpan.FromSeconds(10)), "no delivery");
            return item;
        }

        var first = Next();
        var second = Next();
        Assert.Equal(("job-0", "job-1"), (first.Text, second.Text));
        Assert.False(got.TryTake(out _, 300), "more than the prefetch was delivered");

        await channel.BasicNackAsync(first.Tag, multiple: false, requeue: true);
        var again = Next();
        Assert.Equal(("job-0", true), (again.Text, again.Redelivered));
        await channel.BasicAckAsync(again.Tag, multiple: false);
        await channel.BasicAckAsync(second.Tag, multiple: false);
        var third = Next();
        var fourth = Next();
        Assert.Equal(("job-2", "job-3"), (third.Text, fourth.Text));

        // What a closed channel had not acknowledged comes back, in the order it was in.
        await channel.CloseAsync();
        var other = await ChannelAsync(connection);
        Assert.Equal(["job-2", "job-3", "job-4"], await DrainAsync(other, "work"));

        Assert.Equal(0u, await other.QueueDeleteAsync("work"));
        var gone = await Assert.ThrowsAsync<OperationInterruptedException>(() => other.QueueDeclarePassiveAsync("work"));
        Assert.Equal(404, gone.ShutdownReason!.ReplyCode);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Exchanges_route_and_messages_keep_their_properties(string kind)
    {
        if (await StartAsync(kind) is not { } server) return;
        var channel = await ChannelAsync(await ConnectAsync(server.Port));
        foreach (var name in new[] { "errors", "all", "red", "one" }) await channel.QueueDeclareAsync(name, true, false, false);
        await channel.ExchangeDeclareAsync("App.Logs", ExchangeType.Topic);
        await channel.QueueBindAsync("errors", "App.Logs", "app.*.error");
        await channel.QueueBindAsync("all", "App.Logs", "#");

        var properties = new BasicProperties
        {
            ContentType = "application/json",
            CorrelationId = "c-1",
            ReplyTo = "answers",
            Headers = new Dictionary<string, object?> { ["colour"] = "red" },
            Persistent = true,
        };
        await channel.BasicPublishAsync("App.Logs", "app.api.error", false, properties, Bytes("boom"));
        await channel.BasicPublishAsync("App.Logs", "app.api.info", Bytes("fine"));

        var error = await GetAsync(channel, "errors");
        Assert.Equal(("boom", "App.Logs", "app.api.error"), (Text(error.Body), error.Exchange, error.RoutingKey));
        Assert.Equal(("application/json", "c-1", "answers"), (error.BasicProperties.ContentType, error.BasicProperties.CorrelationId, error.BasicProperties.ReplyTo));
        Assert.Equal("red", Encoding.UTF8.GetString((byte[])error.BasicProperties.Headers!["colour"]!));
        Assert.Equal(["boom", "fine"], await DrainAsync(channel, "all"));

        await channel.QueueBindAsync("red", "amq.headers", string.Empty, new Dictionary<string, object?> { ["x-match"] = "any", ["colour"] = "red" });
        await channel.QueueBindAsync("one", "amq.direct", "k");
        await channel.ExchangeDeclareAsync("fan", ExchangeType.Fanout);
        await channel.ExchangeDeclareAsync("front", ExchangeType.Direct);
        await channel.ExchangeBindAsync("fan", "front", "go");
        await channel.QueueBindAsync("one", "fan", string.Empty);
        await channel.BasicPublishAsync("amq.headers", string.Empty, false, properties, Bytes("by header"));
        await channel.BasicPublishAsync("amq.direct", "k", Bytes("by key"));
        await channel.BasicPublishAsync("front", "go", Bytes("through two exchanges"));
        Assert.Equal(["by header"], await DrainAsync(channel, "red"));
        Assert.Equal(["by key", "through two exchanges"], await DrainAsync(channel, "one"));

        // With mandatory, a message that reaches no queue comes back.
        var returned = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.BasicReturnAsync += (_, e) =>
        {
            returned.TrySetResult($"{e.ReplyCode} {Text(e.Body)}");
            return Task.CompletedTask;
        };
        try
        {
            await channel.BasicPublishAsync("amq.direct", "nobody", mandatory: true, Bytes("lost"));
        }
        catch (PublishException)
        {
            // client versions that track confirmations also throw
        }

        Assert.Equal("312 lost", await returned.Task.WaitAsync(TimeSpan.FromSeconds(10)));

        var missing = await Assert.ThrowsAnyAsync<Exception>(async () => await channel.BasicPublishAsync("no.such", "x", Bytes("x")));
        Assert.Contains("404", missing.ToString());
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Priorities_dead_letter_exchange_expiry_and_length_limit(string kind)
    {
        if (await StartAsync(kind) is not { } server) return;
        var channel = await ChannelAsync(await ConnectAsync(server.Port));

        await channel.QueueDeclareAsync("ranked", true, false, false, new Dictionary<string, object?> { ["x-max-priority"] = 9 });
        await channel.BasicPublishAsync(string.Empty, "ranked", false, new BasicProperties(), Bytes("low"));
        await channel.BasicPublishAsync(string.Empty, "ranked", false, new BasicProperties { Priority = 8 }, Bytes("high"));
        Assert.Equal(["high", "low"], await DrainAsync(channel, "ranked"));

        await channel.ExchangeDeclareAsync("dead", ExchangeType.Direct);
        await channel.QueueDeclareAsync("failed", true, false, false);
        await channel.QueueBindAsync("failed", "dead", "jobs");
        await channel.QueueDeclareAsync("jobs", true, false, false, new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "dead" });
        await channel.BasicPublishAsync(string.Empty, "jobs", Bytes("poison"));
        var poison = await GetAsync(channel, "jobs", autoAck: false);
        await channel.BasicRejectAsync(poison.DeliveryTag, requeue: false);
        var buried = await GetAsync(channel, "failed");
        Assert.Equal(("poison", "dead", "jobs"), (Text(buried.Body), buried.Exchange, buried.RoutingKey));

        // Retry later: a queue nobody reads, whose messages expire into the working queue.
        await channel.QueueDeclareAsync("retry", true, false, false, new Dictionary<string, object?>
        {
            ["x-message-ttl"] = 200, ["x-dead-letter-exchange"] = "", ["x-dead-letter-routing-key"] = "failed",
        });
        await channel.BasicPublishAsync(string.Empty, "retry", Bytes("later"));
        Assert.Equal("later", Text((await GetAsync(channel, "failed")).Body));

        await channel.QueueDeclareAsync("short", true, false, false, new Dictionary<string, object?> { ["x-max-length"] = 2 });
        for (var i = 1; i <= 3; i++) await channel.BasicPublishAsync(string.Empty, "short", Bytes("m" + i));
        Assert.Equal(["m2", "m3"], await DrainAsync(channel, "short"));

        await channel.QueueDeclareAsync("full", true, false, false, new Dictionary<string, object?> { ["x-max-length"] = 1, ["x-overflow"] = "reject-publish" });
        await channel.BasicPublishAsync(string.Empty, "full", Bytes("kept"));
        await Assert.ThrowsAsync<PublishException>(async () => await channel.BasicPublishAsync(string.Empty, "full", Bytes("refused")));
        Assert.Equal(["kept"], await DrainAsync(channel, "full"));

        await channel.BasicPublishAsync(string.Empty, "full", Bytes("purged"));
        Assert.Equal(1u, await channel.QueuePurgeAsync("full"));

        var changed = await Assert.ThrowsAsync<OperationInterruptedException>(() => channel.QueueDeclareAsync("short", true, false, false));
        Assert.Equal(406, changed.ShutdownReason!.ReplyCode);
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_line_protocol_and_amqp_share_the_queues(string kind)
    {
        int amqpPort, linePort;
        if (kind == "net")
        {
            var broker = new MacbethBroker(Path.Combine(_root, "shared"));
            var amqp = new AmqpServer(broker, new AmqpServerOptions { Port = 0 });
            var lines = new Protocol.Line.LineServer(broker, new Protocol.Line.LineServerOptions { Port = 0 });
            amqp.Start();
            lines.Start();
            _cleanup.Add(async () =>
            {
                await lines.DisposeAsync();
                await amqp.DisposeAsync();
                broker.Dispose();
            });
            (amqpPort, linePort) = (amqp.LocalPort, lines.LocalPort);
        }
        else
        {
            if (await StartAsync(kind) is not { } server) return;
            (amqpPort, linePort) = (server.Port, server.Port + 100);
        }

        var channel = await ChannelAsync(await ConnectAsync(amqpPort));
        await using var client = await Sdk.MacbethRustClient.ConnectAsync("127.0.0.1", linePort);

        await channel.QueueDeclareAsync("both", true, false, false);
        // The other protocol reads the body, also of a message with properties (the client adds a header to each).
        await channel.BasicPublishAsync(string.Empty, "both", Bytes("from amqp"));
        var lease = Assert.Single(await client.QueueDequeueAsync("both", 1, TimeSpan.FromSeconds(5)));
        Assert.Equal(("both", "from amqp"), (lease.Topic, Encoding.UTF8.GetString(lease.Payload)));
        Assert.True(await client.QueueAckAsync("both", lease.Token));

        await client.QueueEnqueueAsync("both", "orders/created", Bytes("from lines"));
        var got = await GetAsync(channel, "both");
        Assert.Equal(("from lines", "orders/created"), (Text(got.Body), got.RoutingKey));
    }

    [Fact]
    public void The_network_needs_users()
    {
        using var broker = new MacbethBroker(Path.Combine(_root, "open"));
        Assert.Throws<ArgumentException>(() => new AmqpServer(broker, new AmqpServerOptions { IpAddress = "0.0.0.0" }));
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task The_exclusive_queues_are_gone_when_closing_the_connection_returns(string kind)
    {
        var hash = PasswordHasher.Hash("s3cret-password");
        if (await StartAsync(kind, hash) is not { } server) return;
        var watcher = await ConnectAsync(server.Port, "app", "s3cret-password");
        for (var round = 0; round < 20; round++)
        {
            var connection = await ConnectAsync(server.Port, "app", "s3cret-password");
            var channel = await ChannelAsync(connection);
            var names = new List<string>();
            for (var i = 0; i < 5; i++) names.Add((await channel.QueueDeclareAsync()).QueueName);
            await connection.CloseAsync();

            var look = await ChannelAsync(watcher);
            var gone = await Assert.ThrowsAsync<OperationInterruptedException>(() => look.QueueDeclarePassiveAsync(names[^1]));
            Assert.Equal(404, gone.ShutdownReason!.ReplyCode);
        }
    }

    [Theory]
    [InlineData("net")]
    [InlineData("rust")]
    public async Task Temporary_queues_go_with_their_connection_and_the_rest_survives_a_restart(string kind)
    {
        var hash = PasswordHasher.Hash("s3cret-password");
        if (await StartAsync(kind, hash) is not { } server) return;
        await Assert.ThrowsAsync<BrokerUnreachableException>(() => ConnectAsync(server.Port, "app", "wrong"));
        var connection = await ConnectAsync(server.Port, "app", "s3cret-password");
        var channel = await ChannelAsync(connection);
        var temporary = (await channel.QueueDeclareAsync()).QueueName;
        await channel.BasicPublishAsync(string.Empty, temporary, Bytes("reply"));
        Assert.Equal("reply", Text((await GetAsync(channel, temporary)).Body));

        var other = await ChannelAsync(await ConnectAsync(server.Port, "app", "s3cret-password"));
        var locked = await Assert.ThrowsAsync<OperationInterruptedException>(() => other.QueueDeclarePassiveAsync(temporary));
        Assert.Equal(405, locked.ShutdownReason!.ReplyCode);
        await connection.CloseAsync();

        other = await ChannelAsync(await ConnectAsync(server.Port, "app", "s3cret-password"));
        var gone = await Assert.ThrowsAsync<OperationInterruptedException>(() => other.QueueDeclarePassiveAsync(temporary));
        Assert.Equal(404, gone.ShutdownReason!.ReplyCode);

        other = await ChannelAsync(await ConnectAsync(server.Port, "app", "s3cret-password"));
        await other.ExchangeDeclareAsync("kept", ExchangeType.Topic, durable: true);
        await other.QueueDeclareAsync("kept", true, false, false, new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "kept" });
        await other.QueueDeclareAsync("kept-dead", true, false, false);
        await other.QueueBindAsync("kept", "kept", "in.#");
        await other.QueueBindAsync("kept-dead", "kept", "kept");
        await other.BasicPublishAsync("kept", "in.a", false, new BasicProperties { MessageId = "7", Persistent = true }, Bytes("before"));

        await server.Stop();
        var again = (await StartAsync(kind, hash))!.Value;
        other = await ChannelAsync(await ConnectAsync(again.Port, "app", "s3cret-password"));
        var message = await GetAsync(other, "kept", autoAck: false);
        Assert.Equal(("before", "7", "in.a"), (Text(message.Body), message.BasicProperties.MessageId, message.RoutingKey));
        await other.BasicRejectAsync(message.DeliveryTag, requeue: false);
        // The dead-letter exchange of the queue was kept too: with its routing key the message finds no queue.
        await other.BasicPublishAsync("kept", "in.b", Bytes("after"));
        Assert.Equal("after", Text((await GetAsync(other, "kept")).Body));
    }
}
