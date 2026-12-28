using Macbeth.Orchestra;
using Macbeth.Orchestra.Secrets;
using Macbeth.Orchestra.Setup;
using Macbeth.Core.Security;
using Macbeth.Core.State;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using Macbeth.Server;
using Macbeth.State.Redis;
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
var retentionBytes = config.GetValue("Macbeth:RetentionMegabytes", 1024L) * 1024 * 1024;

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
builder.Services.AddSingleton(_ => new MacbethBroker(dataDirectory, new BrokerOptions { RetentionMaxBytes = retentionBytes }));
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
builder.Services.AddSingleton(sp => new MqttServer(sp.GetRequiredService<MacbethBroker>(), new MqttServerOptions
{
    Port = mqttPort,
    Username = config["Macbeth:Mqtt:Username"],
    Password = config["Macbeth:Mqtt:Password"],
    Acl = sp.GetRequiredService<TopicAcl>(),
    Users = mqttUsers,
    Certificate = certificate,
    RequireClientCertificate = config.GetValue("Macbeth:Mqtt:Tls:RequireClientCertificate", false),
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

app.Run();
