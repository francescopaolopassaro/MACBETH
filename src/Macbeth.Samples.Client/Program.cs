// Sample application: a publisher over MQTT, a queue worker over HTTP (ACK / NACK / dead letters)
// and a stream consumer with committed offsets. Kept deliberately simple.
//
// Configuration (first match wins):
//   ConnectionStrings:macbeth  -> mqtt://host:1883   (injected automatically by the Aspire AppHost)
//   MACBETH_HTTP               -> http://localhost:8080 (Control Plane base URL)
//   MACBETH_API_KEY            -> key of the HTTP API
//   MACBETH_MQTT_USER/PASSWORD -> when the broker requires them (all injected by WithMacbeth)

using System.Net.Http.Json;
using System.Text;
using Macbeth.Aspire.Client;
using Macbeth.Protocol.Mqtt;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder(args);
builder.AddMacbethClient("macbeth");
var host = builder.Build();

var endpoint = host.Services.GetRequiredService<IOptions<MacbethClientOptions>>().Value.Endpoint;
var mqttPort = endpoint.Port > 0 ? endpoint.Port : 1883;
var httpBase = Environment.GetEnvironmentVariable("MACBETH_HTTP") ?? "http://localhost:8080";
using var http = new HttpClient { BaseAddress = new Uri(httpBase) };
if (Environment.GetEnvironmentVariable("MACBETH_API_KEY") is { Length: > 0 } apiKey)
{
    http.DefaultRequestHeaders.Add("X-Api-Key", apiKey);
}

const string queueName = "alerts";
const string streamName = "everything";
const string group = "dashboard";

Console.WriteLine($"MQTT {endpoint.Host}:{mqttPort} · HTTP {httpBase}");

// 1. Set up one queue (only sensor topics) and one stream (everything). Re-running is harmless.
await http.PostAsJsonAsync("/api/v1/queues", new
{
    name = queueName,
    rules = new[] { new { type = "Topic", pattern = "sensors/#" } },
    maxDeliveries = 3,
    leaseSeconds = 10,
});
(await http.PostAsJsonAsync("/api/v1/streams", new { name = streamName, rules = Array.Empty<object>() })).EnsureSuccessStatusCode();

// 2. Publish readings over MQTT. Values from 30 upwards are "bad" and will be rejected by the worker.
await using var publisher = new MqttClient();
await publisher.ConnectAsync(endpoint.Host, mqttPort, clientId: "sample-publisher", keepAliveSeconds: 30,
    username: Environment.GetEnvironmentVariable("MACBETH_MQTT_USER"), password: Environment.GetEnvironmentVariable("MACBETH_MQTT_PASSWORD"));

for (var value = 20; value < 40; value++)
{
    await publisher.PublishAsync("sensors/room1/temp", Encoding.UTF8.GetBytes(value.ToString()), qos: 1);
}

Console.WriteLine("Published 20 readings over MQTT (QoS 1).");

// 3. Queue worker: lease messages, ACK the good ones, NACK the bad ones until they reach the dead-letter log.
while (true)
{
    var leases = await http.PostAsync($"/api/v1/queues/{queueName}/dequeue?max=5", null);
    leases.EnsureSuccessStatusCode();
    var batch = await leases.Content.ReadFromJsonAsync<List<LeaseDto>>() ?? [];

    foreach (var lease in batch)
    {
        var path = int.Parse(lease.Payload) > 30 ? "nack" : "ack";
        await http.PostAsJsonAsync($"/api/v1/queues/{queueName}/{path}", new { token = lease.Token, delaySeconds = 0 });
        Console.WriteLine($"  {lease.Topic} = {lease.Payload} (attempt {lease.Attempt}) -> {path}");
    }

    var stats = await http.GetFromJsonAsync<QueueStatsDto>($"/api/v1/queues/{queueName}/stats");
    if (stats is { Ready: 0, InFlight: 0, Delayed: 0 })
    {
        Console.WriteLine($"Queue drained. Watermark {stats.Watermark}, cursor {stats.Cursor}.");
        break;
    }

    if (batch.Count == 0)
    {
        await Task.Delay(100);
    }
}

// 4. Dead letters: the rejected readings are kept for inspection or replay.
var dead = await http.GetFromJsonAsync<List<DeadLetterDto>>($"/api/v1/queues/{queueName}/dlq?max=100") ?? [];
Console.WriteLine($"Dead letters on '{queueName}': {dead.Count}");

// 5. Stream consumer: read from the last committed offset, process, commit.
var read = await http.GetFromJsonAsync<StreamReadDto>($"/api/v1/streams/{streamName}/read?group={group}&max=100");
Console.WriteLine($"Stream '{streamName}' for group '{group}': {read?.Records.Count ?? 0} new records.");
if (read is not null)
{
    await http.PostAsJsonAsync($"/api/v1/streams/{streamName}/commit", new { group, nextOffset = read.NextOffset });
    Console.WriteLine($"Committed offset {read.NextOffset}.");
}

await publisher.DisconnectAsync();

public sealed record LeaseDto(string Token, long Offset, string Topic, string Payload, string? Key, int Attempt, long ExpiresAtMs);

public sealed record QueueStatsDto(long Watermark, long Cursor, int Ready, int InFlight, int Delayed, int DoneAboveWatermark);

public sealed record DeadLetterDto(long Offset, string Topic, string? Key, long TimestampMs, string Payload);

public sealed record StreamRecordDto(long Offset, string Topic, string? Key, long TimestampMs, string Payload);

public sealed record StreamReadDto(List<StreamRecordDto> Records, long NextOffset);
