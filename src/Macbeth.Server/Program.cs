using Macbeth.Orchestra;
using Macbeth.Orchestra.Secrets;
using Macbeth.Orchestra.Setup;
using Macbeth.Core.Security;
using Macbeth.Core.State;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;
using System.Security.Cryptography.X509Certificates;
using Macbeth.Protocol.Mqtt;
using Macbeth.Server;
using Macbeth.State.Redis;
using Macbeth.Storage.Log;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;

var dataDirectory = config["Macbeth:DataDirectory"] ?? "./data";

// First-run wizard: macbeth.Server --setup
if (args.Contains("--setup"))
{
    await SetupWizard.RunAsync(Console.In, Console.Out, dataDirectory);
    return;
}

var mqttPort = config.GetValue("Macbeth:MqttPort", 1883);
// Message logs: Macbeth:Log:RetentionDays, RetentionMegabytes (0: no limit), SegmentMegabytes, SegmentHours, RetentionCheckSeconds.
var retentionBytes = config.GetValue("Macbeth:Log:RetentionMegabytes", config.GetValue("Macbeth:RetentionMegabytes", 1024L)) * 1024 * 1024;
var retentionDays = config.GetValue("Macbeth:Log:RetentionDays", 0.0);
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

ISecretStore secrets;
if (provider == SecretStoreFactory.Postgres)
{
    var postgres = new PostgresSecretStore(connectionString);
    await postgres.MigrateAsync();
    secrets = SecretStoreFactory.Create(provider, connectionString, SetupStore.LoadMasterKey(dataDirectory, create: false));
}
else if (provider == SecretStoreFactory.Redis && string.IsNullOrWhiteSpace(config.GetConnectionString("redis")))
{
    secrets = SecretStoreFactory.Create(provider, connectionString, SetupStore.LoadMasterKey(dataDirectory, create: false));
}
else
{
    secrets = new InMemorySecretStore();
}

builder.Services.AddSingleton(secrets);
builder.Services.AddSingleton<Macbeth.Orchestra.Platform.ICommandRunner>(new Macbeth.Orchestra.Platform.ProcessCommandRunner());
var clustered = !string.IsNullOrWhiteSpace(config["Macbeth:Cluster:NodeId"]);
builder.Services.AddSingleton(_ => new MacbethBroker(dataDirectory, new BrokerOptions
{
    RetentionMaxBytes = retentionBytes,
    RetentionMaxAge = retentionDays > 0 ? TimeSpan.FromDays(retentionDays) : null,
    LogOptions = logOptions,
    Replicated = clustered,
}));
builder.Services.AddSingleton(new TopicAcl());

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
builder.Services.AddHostedService<MaintenanceService>();

// State services: Redis when a Redis connection is configured or chosen by the wizard, otherwise in-process memory.
var redis = config.GetConnectionString("redis");
if (string.IsNullOrWhiteSpace(redis) && provider == SecretStoreFactory.Redis)
{
    redis = connectionString;
}

if (!string.IsNullOrWhiteSpace(redis))
{
    builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redis));
    builder.Services.AddSingleton(sp => new RedisStateStore(sp.GetRequiredService<IConnectionMultiplexer>()));
    builder.Services.AddSingleton<IPresenceStore>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IDeduplicationStore>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IRateLimiter>(sp => sp.GetRequiredService<RedisStateStore>());
    builder.Services.AddSingleton<IDeviceShadowStore>(sp => sp.GetRequiredService<RedisStateStore>());
}
else
{
    builder.Services.AddSingleton(new InMemoryStateStore());
    builder.Services.AddSingleton<IPresenceStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IDeduplicationStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IRateLimiter>(sp => sp.GetRequiredService<InMemoryStateStore>());
    builder.Services.AddSingleton<IDeviceShadowStore>(sp => sp.GetRequiredService<InMemoryStateStore>());
}

var app = builder.Build();

app.MapGet("/", () => Results.Ok(new { name = "MACBETH", description = "MQTT And Cloud Broker for Event Transport Handling" }));
app.MapMacbethOrchestra();
app.MapMacbethState();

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
        Join = bool.TryParse(config["Macbeth:Cluster:Join"], out var join) && join,
    });
    app.Lifetime.ApplicationStopping.Register(node.Dispose);
    app.MapGet("/cluster", (HttpRequest request) => apiKeys.TryValidate(request.Headers["X-Api-Key"].FirstOrDefault(), out _)
        ? Results.Ok(new { node = nodeId, role = node.Role.ToString(), term = node.Term, leader = node.Leader, members = node.Members })
        : Results.Unauthorized());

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
    Console.WriteLine($"Cluster node {nodeId}.");
}

app.Run();

/// <summary>Body of POST /cluster/nodes.</summary>
internal sealed record ClusterMember(string Node, string Address);
