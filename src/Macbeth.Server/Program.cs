using Macbeth.Orchestra;
using Macbeth.Orchestra.Auth;
using Macbeth.Orchestra.Secrets;
using Macbeth.Orchestra.Setup;
using Macbeth.Core.Security;
using Macbeth.Core.State;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using System.Security.Cryptography.X509Certificates;
using Macbeth.Protocol.Mqtt;
using Macbeth.Server;
using Macbeth.State.Postgres;
using Macbeth.State.Redis;
using Macbeth.Storage.Log;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;

var dataDirectory = config["Macbeth:DataDirectory"] ?? "./data";

// HTTPS with a certificate the server makes itself: Macbeth:Https:Auto, extra names in Macbeth:Https:Names.
if (config.GetValue("Macbeth:Https:Auto", false) && !args.Contains("--setup") && !args.Contains("--rotate-master-key"))
{
    var addresses = string.Join(';', new[] { config["urls"], config["https_ports"] is { Length: > 0 } ? "https://" : null }
        .Concat(config.GetSection("Kestrel:Endpoints").GetChildren().Select(e => e["Url"])));
    if (!addresses.Contains("https://", StringComparison.OrdinalIgnoreCase))
    {
        Console.Error.WriteLine("Macbeth:Https:Auto is set, but no address starts with https://: use for example --urls https://0.0.0.0:8443");
        Environment.ExitCode = 1;
        return;
    }

    var httpsCertificate = Macbeth.Server.GeneratedCertificate.LoadOrCreate(Path.Combine(dataDirectory, "tls"),
        (config["Macbeth:Https:Names"] ?? string.Empty).Split([',', ';'], StringSplitOptions.RemoveEmptyEntries));
    builder.WebHost.ConfigureKestrel(o => o.ConfigureHttpsDefaults(h => h.ServerCertificate = httpsCertificate));
    Console.WriteLine($"HTTPS with a self-signed certificate: clients trust {Path.GetFullPath(Path.Combine(dataDirectory, "tls", "http.pem"))}");
}

// First-run wizard: macbeth.Server --setup
if (args.Contains("--setup"))
{
    await SetupWizard.RunAsync(Console.In, Console.Out, dataDirectory);
    return;
}

// Changing the master key, with the servers stopped: Macbeth.Server --rotate-master-key <file with the new key>
if (Array.IndexOf(args, "--rotate-master-key") is var rotate and >= 0)
{
    await MasterKeyRotation.RunAsync(Console.Out, dataDirectory, args[rotate + 1]);
    return;
}

var mqttPort = config.GetValue("Macbeth:MqttPort", 1883);
// Message logs: Macbeth:Log:RetentionDays, RetentionMegabytes (0: no limit), SegmentMegabytes, SegmentHours, RetentionCheckSeconds.
var retentionBytes = config.GetValue("Macbeth:Log:RetentionMegabytes", config.GetValue("Macbeth:RetentionMegabytes", 1024L)) * 1024 * 1024;
var retentionDays = config.GetValue("Macbeth:Log:RetentionDays", 0.0);
// Compaction of the main log. Not set: with every retention check. Set: on its own interval, or never with 0.
var compactionSeconds = config.GetValue<int?>("Macbeth:Log:CompactionIntervalSeconds");
var segmentHours = config.GetValue("Macbeth:Log:SegmentHours", 24.0);
var logOptions = new PartitionLogOptions
{
    SegmentMaxBytes = Math.Max(1, config.GetValue("Macbeth:Log:SegmentMegabytes", 64L)) * 1024 * 1024,
    SegmentMaxAge = segmentHours > 0 ? TimeSpan.FromHours(segmentHours) : null,
};

// Database chosen by the setup wizard. Without a setup file the server runs in memory, for development.
var setup = SetupStore.Load(dataDirectory);
var provider = setup?.Provider ?? SecretStoreFactory.Memory;
var connectionString = string.Empty;
if (setup is not null && setup.ProtectedConnectionString.Length > 0)
{
    using var masterKey = SetupStore.LoadMasterKey(dataDirectory, create: false);
    connectionString = masterKey.Unprotect(setup.ProtectedConnectionString);
}

if (setup is null)
{
    Console.WriteLine("No setup file found: running with in-memory storage (development). Run 'Macbeth.Server --setup' for production.");
}

if (provider == SecretStoreFactory.Postgres)
{
    await new PostgresSecretStore(connectionString).MigrateAsync();
}

var secrets = SecretStoreFactory.ForSetup(provider, connectionString, () => SetupStore.LoadMasterKey(dataDirectory, create: false));
builder.Services.AddSingleton(secrets);
// Accounts live in the secret store; the first one is admin/admin, which must be changed before anything else.
builder.Services.AddSingleton(new LocalUserService(secrets));
builder.Services.AddSingleton(new SessionStore(new Macbeth.Orchestra.Auth.SecretSessionBackend(secrets)));
builder.Services.AddSingleton<Macbeth.Orchestra.Platform.ICommandRunner>(new Macbeth.Orchestra.Platform.ProcessCommandRunner());
var clustered = !string.IsNullOrWhiteSpace(config["Macbeth:Cluster:NodeId"]);
if (clustered && compactionSeconds > 0)
{
    throw new InvalidOperationException("Macbeth:Log:CompactionIntervalSeconds: compaction is off in cluster mode.");
}
var acl = new TopicAcl();
builder.Services.AddSingleton(_ => new MacbethBroker(dataDirectory, new BrokerOptions
{
    RetentionMaxBytes = retentionBytes,
    CompactWithRetention = compactionSeconds is null,
    RetentionMaxAge = retentionDays > 0 ? TimeSpan.FromDays(retentionDays) : null,
    LogOptions = logOptions,
    Replicated = clustered,
    // Set on every .NET node of a cluster that has Rust nodes: queues, exchanges and streams then follow the Rust rules.
    Portable = clustered && builder.Configuration.GetValue("Macbeth:Cluster:Portable", false),
    Acl = acl,
}));
builder.Services.AddSingleton(acl);

// Orchestra API keys. Priority: configured admin key, then the key saved by the wizard, then a generated key printed once.
var apiKeys = new ApiKeyStore();
var configuredAdminKey = config["Macbeth:Orchestra:AdminKey"];
if (!string.IsNullOrWhiteSpace(configuredAdminKey))
{
    apiKeys.Register(configuredAdminKey, ApiRole.Admin);
}
else if (setup is not null)
{
    apiKeys.RegisterHash(setup.AdminKeyHash, ApiRole.Admin);
}
else
{
    Console.WriteLine($"MACBETH admin API key (shown once, store it now): {apiKeys.Create(ApiRole.Admin)}");
}

builder.Services.AddSingleton(apiKeys);

// MQTT users (PBKDF2 hashes) and optional TLS / mutual TLS.
var mqttUsers = config.GetSection("Macbeth:Mqtt:Users").GetChildren()
    .ToDictionary(s => s.Key, s => s.Value ?? string.Empty, StringComparer.Ordinal);
// TLS is optional. Without a certificate path the MQTT port is plain TCP, which is the simplest way to start a first project.
var certificatePath = config["Macbeth:Mqtt:Tls:CertificatePath"];
var certificate = string.IsNullOrWhiteSpace(certificatePath)
    ? null
    : System.Security.Cryptography.X509Certificates.X509CertificateLoader.LoadPkcs12FromFile(certificatePath, config["Macbeth:Mqtt:Tls:CertificatePassword"]);
Console.WriteLine(certificate is null
    ? $"MQTT on port {mqttPort}: plain TCP (no TLS). Set Macbeth:Mqtt:Tls:CertificatePath to enable TLS."
    : $"MQTT on port {mqttPort}: TLS enabled.");
// Anonymous MQTT is for one machine only: without credentials the listener stays on loopback,
// unless Macbeth:Mqtt:AllowAnonymous says that open network access is wanted.
var mqttUsername = string.IsNullOrEmpty(config["Macbeth:Mqtt:Username"]) ? null : config["Macbeth:Mqtt:Username"];
var mqttHasCredentials = mqttUsers.Count > 0 || mqttUsername is not null;
var mqttAddress = config["Macbeth:Mqtt:IpAddress"] ?? "0.0.0.0";
if (!mqttHasCredentials && !config.GetValue("Macbeth:Mqtt:AllowAnonymous", false) && mqttAddress != "127.0.0.1")
{
    mqttAddress = "127.0.0.1";
    Console.WriteLine("MQTT has no users: listening on 127.0.0.1 only. Configure Macbeth:Mqtt:Users (or Username), or set Macbeth:Mqtt:AllowAnonymous=true.");
}

builder.Services.AddSingleton(sp => new MqttServer(sp.GetRequiredService<MacbethBroker>(), new MqttServerOptions
{
    Port = mqttPort,
    IpAddress = mqttAddress,
    Username = mqttUsername,
    Password = config["Macbeth:Mqtt:Password"],
    Acl = sp.GetRequiredService<TopicAcl>(),
    Users = mqttUsers,
    Certificate = certificate,
    RequireClientCertificate = config.GetValue("Macbeth:Mqtt:Tls:RequireClientCertificate", false),
    SessionExpiry = config.GetValue("Macbeth:Mqtt:SessionExpiryHours", 0d) is > 0 and var hours ? TimeSpan.FromHours(hours) : null,
}));
builder.Services.AddHostedService<MqttHostedService>();

// AMQP 0-9-1 for RabbitMQ clients (Macbeth:Amqp:Port, usually 5672; off by default). In a cluster, Macbeth:Amqp:Peers:<node>=host:port says where the others serve.
if (config.GetValue("Macbeth:Amqp:Port", 0) is > 0 and var amqpPort)
{
    var amqpPfx = config["Macbeth:Amqp:Tls:CertificatePath"];
    var amqpOptions = new Macbeth.Protocol.Amqp.AmqpServerOptions
    {
        Port = amqpPort,
        IpAddress = config["Macbeth:Amqp:IpAddress"] ?? "127.0.0.1",
        Users = config.GetSection("Macbeth:Amqp:Users").GetChildren().ToDictionary(s => s.Key, s => s.Value ?? string.Empty, StringComparer.Ordinal),
        Certificate = string.IsNullOrWhiteSpace(amqpPfx) ? null : X509CertificateLoader.LoadPkcs12FromFile(amqpPfx, config["Macbeth:Amqp:Tls:CertificatePassword"]),
        AllowAnonymous = config.GetValue("Macbeth:Amqp:AllowAnonymous", false),
        Peers = config.GetSection("Macbeth:Amqp:Peers").GetChildren().ToDictionary(s => s.Key, s => s.Value ?? string.Empty, StringComparer.Ordinal),
    };
    builder.Services.AddSingleton(sp => new Macbeth.Protocol.Amqp.AmqpServer(sp.GetRequiredService<MacbethBroker>(), amqpOptions));
    builder.Services.AddHostedService<AmqpHostedService>();
}

// The line protocol of the Rust server (Macbeth:Line:Port; off by default).
if (config.GetValue("Macbeth:Line:Port", 0) is > 0 and var linePort)
{
    var linePfx = config["Macbeth:Line:Tls:CertificatePath"];
    var lineAuthority = config["Macbeth:Line:Tls:AuthorityPath"];
    var lineOptions = new Macbeth.Protocol.Line.LineServerOptions
    {
        Port = linePort,
        IpAddress = config["Macbeth:Line:IpAddress"] ?? "127.0.0.1",
        Token = config["Macbeth:Line:Token"] is { Length: > 0 } lineToken ? lineToken : null,
        Certificate = string.IsNullOrWhiteSpace(linePfx) ? null : X509CertificateLoader.LoadPkcs12FromFile(linePfx, config["Macbeth:Line:Tls:CertificatePassword"]),
        ClientAuthority = string.IsNullOrWhiteSpace(lineAuthority) ? null : X509CertificateLoader.LoadCertificateFromFile(lineAuthority),
        AllowAnonymous = config.GetValue("Macbeth:Line:AllowAnonymous", false),
        Users = config.GetSection("Macbeth:Line:Users").GetChildren().ToDictionary(s => s.Key, s => s.Value ?? string.Empty, StringComparer.Ordinal),
        Acl = acl,
    };
    builder.Services.AddSingleton(sp => new Macbeth.Protocol.Line.LineServer(sp.GetRequiredService<MacbethBroker>(), lineOptions with { Locks = sp.GetService<ILockStore>() }));
    builder.Services.AddHostedService<LineHostedService>();
}

builder.Services.AddHostedService<MaintenanceService>();

// State services: in Redis or PostgreSQL when a connection is configured or chosen by the wizard, otherwise in process memory.
// A configured connection wins over the database of the wizard; with both configured, Redis is used.
var redis = config.GetConnectionString("redis");
var postgres = config.GetConnectionString("postgres");
if (string.IsNullOrWhiteSpace(redis) && string.IsNullOrWhiteSpace(postgres))
{
    redis = provider == SecretStoreFactory.Redis ? connectionString : null;
    postgres = provider == SecretStoreFactory.Postgres ? connectionString : null;
}

if (!string.IsNullOrWhiteSpace(redis))
{
    builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redis));
    builder.Services.AddSingleton(sp => new RedisStateStore(sp.GetRequiredService<IConnectionMultiplexer>()));
    builder.Services.AddSingleton<IPresenceStore>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IDeduplicationStore>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IRateLimiter>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IDeviceShadowStore>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<ILockStore>(sp => sp.GetRequiredService<RedisStateStore>());
}
else if (!string.IsNullOrWhiteSpace(postgres))
{
    var state = new PostgresStateStore(postgres);
    await state.EnsureSchemaAsync();
    builder.Services.AddSingleton(state);
    builder.Services.AddSingleton<IPresenceStore>(state);
    builder.Services.AddSingleton<IDeduplicationStore>(state);
    builder.Services.AddSingleton<IRateLimiter>(state);
    builder.Services.AddSingleton<IDeviceShadowStore>(state);
    builder.Services.AddSingleton<ILockStore>(state);
}
else
{
    builder.Services.AddSingleton(new InMemoryStateStore());
    builder.Services.AddSingleton<IPresenceStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IDeduplicationStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IRateLimiter>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IDeviceShadowStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
    // In the memory of one node a lock would not exclude the clients of the others.
    // In a cluster without a database the locks are in the replicated log.
    builder.Services.AddSingleton<ILockStore>(sp => clustered ? sp.GetRequiredService<MacbethBroker>().ClusterLocks : sp.GetRequiredService<InMemoryStateStore>());
}

var app = builder.Build();

app.MapGet("/", () => Results.Ok(new { name = "MACBETH", description = "MQTT And Cloud Broker for Event Transport Handling" }));
app.MapMacbethOrchestra();
app.MapMacbethState();
app.MapMacbethAuth();
app.MapMacbethUi();
await app.Services.GetRequiredService<LocalUserService>().EnsureDefaultAdminAsync(initialPassword: config["MACBETH_ADMIN_PASSWORD"]);

// Make sure the broker is closed cleanly when the host stops.
var broker = app.Services.GetRequiredService<MacbethBroker>();
app.Lifetime.ApplicationStopped.Register(broker.Dispose);

// Cluster mode: Macbeth:Cluster:NodeId, Listen, Peers:<node>=<host:port>, Token, and Tls:* off this machine.
var nodeId = config["Macbeth:Cluster:NodeId"];
if (!string.IsNullOrWhiteSpace(nodeId))
{
    X509Certificate2? Pfx(string name) => config[$"Macbeth:Cluster:Tls:{name}"] is { Length: > 0 } path
        ? X509CertificateLoader.LoadPkcs12FromFile(path, config["Macbeth:Cluster:Tls:CertificatePassword"])
        : null;
    ClusterTls? tls = null;
    if (config["Macbeth:Cluster:Tls:AuthorityPath"] is { Length: > 0 } authority)
    {
        var own = Pfx("CertificatePath") ?? throw new InvalidOperationException("Macbeth:Cluster:Tls:CertificatePath is missing.");
        tls = new ClusterTls(own, Pfx("ClientCertificatePath") ?? own, X509CertificateLoader.LoadCertificateFromFile(authority));
    }

    var node = Macbeth.Delivery.Replication.ClusterNode.Start(broker, new ClusterOptions
    {
        NodeId = nodeId,
        Listen = config["Macbeth:Cluster:Listen"] ?? throw new InvalidOperationException("Macbeth:Cluster:Listen is missing."),
        Peers = config.GetSection("Macbeth:Cluster:Peers").GetChildren().ToDictionary(s => s.Key, s => s.Value ?? string.Empty, StringComparer.Ordinal),
        Token = config["Macbeth:Cluster:Token"] ?? string.Empty,
        Tls = tls,
        SnapshotEntries = long.TryParse(config["Macbeth:Cluster:SnapshotEntries"], out var every) && every > 0 ? every : 10_000,
        ElectionTimeout = TimeSpan.FromMilliseconds(long.TryParse(config["Macbeth:Cluster:ElectionMs"], out var election) && election > 0 ? election : 600),
        Join = bool.TryParse(config["Macbeth:Cluster:Join"], out var join) && join,
        PartitionGroups = int.TryParse(config["Macbeth:Cluster:PartitionGroups"], out var groups) ? groups : 0,
    });
    app.Lifetime.ApplicationStopping.Register(node.Dispose);
    app.MapGet("/cluster", (HttpRequest request) => apiKeys.TryValidate(request.Headers["X-Api-Key"].FirstOrDefault(), out _)
        ? Results.Ok(new { node = nodeId, role = node.Role.ToString(), term = node.Term, leader = node.Leader, members = node.Members })
        : Results.Unauthorized());

    // Which node takes the publishes of each partition.
    app.MapGet("/cluster/partitions/{topic}", (HttpRequest request, string topic) =>
        !apiKeys.TryValidate(request.Headers["X-Api-Key"].FirstOrDefault(), out _) ? Results.Unauthorized()
        : broker.GetPartitionedTopic(topic) is not { } found ? Results.NotFound()
        : Results.Ok(Enumerable.Range(0, found.PartitionCount).Select(p => new { partition = p, leader = node.PartitionLeader(topic, p) })));

    // Changing the members takes an admin key.
    IResult Change(HttpRequest request, Action change)
    {
        if (!apiKeys.TryValidate(request.Headers["X-Api-Key"].FirstOrDefault(), out var role)) return Results.Unauthorized();
        if (role != ApiRole.Admin) return Results.StatusCode(StatusCodes.Status403Forbidden);
        try
        {
            change();
            return Results.Ok(new { members = node.Members });
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(new { error = ex.Message });
        }
        catch (Exception ex) when (ex is InvalidOperationException or Macbeth.Delivery.Replication.NotLeaderException)
        {
            return Results.Conflict(new { error = ex.Message });
        }
        catch (TimeoutException ex)
        {
            return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status504GatewayTimeout);
        }
    }

    app.MapPost("/cluster/nodes", (HttpRequest request, ClusterMember member) => Change(request, () => node.AddNode(member.Node, member.Address)));
    app.MapDelete("/cluster/nodes/{id}", (HttpRequest request, string id) => Change(request, () => node.RemoveNode(id)));
    app.MapPost("/cluster/queues/convert", (HttpRequest request) => Change(request, () => broker.ConvertQueues()));
    Console.WriteLine($"Cluster node {nodeId}.");
}

app.Run();

/// <summary>Body of POST /cluster/nodes.</summary>
internal sealed record ClusterMember(string Node, string Address);
