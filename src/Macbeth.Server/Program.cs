using Macbeth.Orchestra;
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
var mqttPort = config.GetValue("Macbeth:MqttPort", 1883);
var retentionBytes = config.GetValue("Macbeth:RetentionMegabytes", 1024L) * 1024 * 1024;

builder.Services.AddSingleton(_ => new MacbethBroker(dataDirectory, new BrokerOptions { RetentionMaxBytes = retentionBytes }));
builder.Services.AddSingleton(new TopicAcl());
builder.Services.AddSingleton(sp => new MqttServer(sp.GetRequiredService<MacbethBroker>(), new MqttServerOptions
{
    Port = mqttPort,
    Username = config["Macbeth:Mqtt:Username"],
    Password = config["Macbeth:Mqtt:Password"],
    Acl = sp.GetRequiredService<TopicAcl>(),
}));
builder.Services.AddHostedService<MqttHostedService>();
builder.Services.AddHostedService<MaintenanceService>();

// State services: Redis when a "redis" connection string is configured, otherwise in-process memory.
var redis = config.GetConnectionString("redis");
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
