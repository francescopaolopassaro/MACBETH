// MQTT publish benchmark: QoS 1, each publisher waits for the PUBACK before sending the next message.
// It speaks plain MQTT, so the same run can be aimed at MACBETH (.NET or Rust) or at another broker.
//   dotnet run -c Release --project tools/Macbeth.Bench -- <host> <port> [publishers] [seconds] [payload bytes]
using System.Diagnostics;
using Macbeth.Protocol.Mqtt;

if (args.Length < 2)
{
    Console.Error.WriteLine("usage: <host> <port> [publishers=1] [seconds=10] [payload=100]");
    return 1;
}

var (host, port) = (args[0], int.Parse(args[1]));
var publishers = args.Length > 2 ? int.Parse(args[2]) : 1;
var seconds = args.Length > 3 ? int.Parse(args[3]) : 10;
var payload = new byte[args.Length > 4 ? int.Parse(args[4]) : 100];
var user = Environment.GetEnvironmentVariable("MACBETH_MQTT_USER");
var password = Environment.GetEnvironmentVariable("MACBETH_MQTT_PASSWORD");

var clients = new MqttClient[publishers];
for (var i = 0; i < publishers; i++)
{
    clients[i] = new MqttClient();
    await clients[i].ConnectAsync(host, port, $"bench-{i}", user, password);
}

var latencies = new List<double>[publishers];
var clock = Stopwatch.StartNew();
await Task.WhenAll(Enumerable.Range(0, publishers).Select(i => Task.Run(async () =>
{
    var mine = latencies[i] = new List<double>(100_000);
    while (clock.Elapsed.TotalSeconds < seconds)
    {
        var start = Stopwatch.GetTimestamp();
        await clients[i].PublishAsync($"bench/{i}", payload, qos: 1);
        mine.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
    }
})));
var elapsed = clock.Elapsed.TotalSeconds;

var all = latencies.SelectMany(l => l).Order().ToArray();
Console.WriteLine($"publishers={publishers} messages={all.Length} rate={all.Length / elapsed:F0}/s p50={all[all.Length / 2]:F2}ms p99={all[(int)(all.Length * 0.99)]:F2}ms");
foreach (var client in clients) await client.DisposeAsync();
return 0;
