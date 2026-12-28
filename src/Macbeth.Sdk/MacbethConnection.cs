using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Sdk;

/// <summary>A message received by a subscription.</summary>
public sealed record MacbethMessage(string Topic, ReadOnlyMemory<byte> Payload)
{
    public string Text => Encoding.UTF8.GetString(Payload.Span);

    public T? Json<T>() => JsonSerializer.Deserialize<T>(Payload.Span);
}

/// <summary>
/// One connection to MACBETH for one service instance. The service is announced under
/// <c>services/{service}/{instance}/status</c> with a heartbeat; if the process dies, the broker publishes
/// the retained <c>offline</c> status (last-will), so the Orchestra view shows it as down.
/// </summary>
public sealed class MacbethConnection : IAsyncDisposable
{
    private static readonly TimeSpan Heartbeat = TimeSpan.FromSeconds(10);

    private readonly MqttClient _client = new();
    private readonly List<(string Filter, Func<MacbethMessage, Task> Handler)> _handlers = [];
    private readonly CancellationTokenSource _stop = new();
    private readonly string _statusTopic;
    private readonly string _service;
    private readonly string _instance;
    private Task? _pump;
    private Task? _beat;

    private MacbethConnection(string service, string instance)
    {
        _service = service;
        _instance = instance;
        _statusTopic = StatusTopic(service, instance);
    }

    /// <summary>Topic used for a service instance's presence.</summary>
    public static string StatusTopic(string service, string instance) => $"services/{service}/{instance}/status";

    /// <summary>
    /// Connects to MACBETH. <paramref name="url"/> looks like <c>mqtt://user:password@host:1883</c>;
    /// the user and password are optional for a local server without authentication.
    /// </summary>
    public static async Task<MacbethConnection> ConnectAsync(string url, string serviceName, string? instanceName = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceName);
        var uri = new Uri(url);
        var instance = instanceName ?? $"{Environment.MachineName}-{Environment.ProcessId}";
        var connection = new MacbethConnection(serviceName, instance);

        var userInfo = uri.UserInfo.Split(':', 2);
        var username = userInfo[0].Length > 0 ? Uri.UnescapeDataString(userInfo[0]) : null;
        var password = userInfo.Length > 1 ? Uri.UnescapeDataString(userInfo[1]) : null;

        var will = new MqttWill(connection._statusTopic, Presence(serviceName, instance, "offline"), Qos: 1, Retain: true);
        await connection._client.ConnectAsync(uri.Host, uri.Port > 0 ? uri.Port : 1883, $"{serviceName}-{instance}",
            username, password, keepAliveSeconds: 15, will: will, cancellationToken: cancellationToken);

        await connection._client.PublishAsync(connection._statusTopic, Presence(serviceName, instance, "online"), qos: 1, retain: true, cancellationToken: cancellationToken);
        connection._beat = connection.BeatAsync();
        connection._pump = connection.PumpAsync();
        return connection;
    }

    /// <summary>Publishes a payload. Strings and byte arrays are sent as-is; any other object is sent as JSON.</summary>
    public Task PublishAsync(string topic, object payload, bool retain = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ReadOnlyMemory<byte> bytes = payload switch
        {
            string text => Encoding.UTF8.GetBytes(text),
            byte[] raw => raw,
            ReadOnlyMemory<byte> memory => memory,
            _ => JsonSerializer.SerializeToUtf8Bytes(payload),
        };
        return _client.PublishAsync(topic, bytes, qos: 1, retain: retain, cancellationToken: cancellationToken);
    }

    /// <summary>Subscribes to a filter (MQTT wildcards <c>+</c> and <c>#</c> are supported). The handler runs for every matching message.</summary>
    public async Task SubscribeAsync(string filter, Func<MacbethMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        _handlers.Add((filter, handler));
        await _client.SubscribeAsync(filter, qos: 1, cancellationToken: cancellationToken);
    }

    /// <summary>Stops the heartbeat, announces offline, and disconnects.</summary>
    public async ValueTask DisposeAsync()
    {
        _stop.Cancel();
        try
        {
            await _client.PublishAsync(_statusTopic, Presence(_service, _instance, "offline"), qos: 1, retain: true);
            await _client.DisconnectAsync();
        }
        catch (Exception)
        {
            // The connection may already be gone; the last-will covers that case.
        }

        await _client.DisposeAsync();
        _stop.Dispose();
    }

    private async Task BeatAsync()
    {
        using var timer = new PeriodicTimer(Heartbeat);
        while (await timer.WaitForNextTickAsync(_stop.Token))
        {
            try
            {
                await _client.PublishAsync(_statusTopic, Presence(_service, _instance, "online"), qos: 1, retain: true, cancellationToken: _stop.Token);
            }
            catch (Exception) when (!_stop.IsCancellationRequested)
            {
                // Keep trying on the next tick; the broker keeps the last retained status meanwhile.
            }
        }
    }

    private async Task PumpAsync()
    {
        await foreach (var received in _client.Messages.ReadAllAsync(_stop.Token))
        {
            var message = new MacbethMessage(received.Topic, received.Payload);
            foreach (var (filter, handler) in _handlers)
            {
                if (TopicMatcher.Matches(filter, received.Topic))
                {
                    await handler(message);
                }
            }
        }
    }

    private static byte[] Presence(string service, string instance, string status) =>
        JsonSerializer.SerializeToUtf8Bytes(new
        {
            service,
            instance,
            status,
            lastSeenUtc = DateTimeOffset.UtcNow,
        });
}
