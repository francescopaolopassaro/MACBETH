using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Sdk;

/// <summary>A message received by a subscription.</summary>
public sealed record MacbethMessage(string Topic, ReadOnlyMemory<byte> Payload)
{
    public string Text => Encoding.UTF8.GetString(Payload.Span);

    public T? Json<T>() => JsonSerializer.Deserialize<T>(Payload.Span, MacbethJson.Options);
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
    private readonly string _tenant;
    private Task? _pump;
    private Task? _beat;

    private MacbethConnection(string tenant, string service, string instance)
    {
        _tenant = tenant;
        _service = service;
        _instance = instance;
        _statusTopic = StatusTopic(service, instance, tenant);
    }

    /// <summary>The tenant used when none is given.</summary>
    public const string DefaultTenant = "default";

    /// <summary>
    /// Topic used for a service instance's presence. Every tenant has its own space:
    /// <c>tenants/{tenant}/services/{service}/{instance}/status</c>.
    /// </summary>
    public static string StatusTopic(string service, string instance, string tenant = DefaultTenant) =>
        $"tenants/{tenant}/services/{service}/{instance}/status";

    /// <summary>The tenant this connection belongs to.</summary>
    public string Tenant => _tenant;

    /// <summary>Tenant names: lowercase letters, digits and '-', 1 to 63 characters, starting with a letter or digit.</summary>
    public static bool IsValidTenant(string tenant) =>
        System.Text.RegularExpressions.Regex.IsMatch(tenant ?? string.Empty, "^[a-z0-9][a-z0-9-]{0,62}$");

    /// <summary>Full broker topic for a topic the application uses, inside this connection's tenant.</summary>
    public string ScopedTopic(string topic) => $"tenants/{_tenant}/{topic}";

    /// <summary>
    /// Connects to MACBETH. <paramref name="url"/> looks like <c>mqtt://user:password@host:1883</c>;
    /// the user and password are optional for a local server without authentication.
    /// </summary>
    public static async Task<MacbethConnection> ConnectAsync(string url, string serviceName, string? instanceName = null, CancellationToken cancellationToken = default, string tenant = DefaultTenant)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceName);
        if (!IsValidTenant(tenant))
        {
            throw new ArgumentException("Tenant names are 1-63 lowercase letters, digits or '-'.", nameof(tenant));
        }

        var uri = new Uri(url);
        var instance = instanceName ?? $"{Environment.MachineName}-{Environment.ProcessId}";
        var connection = new MacbethConnection(tenant, serviceName, instance);

        var userInfo = uri.UserInfo.Split(':', 2);
        var username = userInfo[0].Length > 0 ? Uri.UnescapeDataString(userInfo[0]) : null;
        var password = userInfo.Length > 1 ? Uri.UnescapeDataString(userInfo[1]) : null;

        var will = new MqttWill(connection._statusTopic, Presence(serviceName, instance, "offline", tenant), Qos: 1, Retain: true);
        await connection._client.ConnectAsync(uri.Host, uri.Port > 0 ? uri.Port : 1883, $"{serviceName}-{instance}",
            username, password, keepAliveSeconds: 15, will: will, cancellationToken: cancellationToken);

        await connection._client.PublishAsync(connection._statusTopic, Presence(serviceName, instance, "online", tenant), qos: 1, retain: true, cancellationToken: cancellationToken);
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
        return _client.PublishAsync(ScopedTopic(topic), bytes, qos: 1, retain: retain, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Publishes many messages with at most <paramref name="maxInFlight"/> unacknowledged at a time.
    /// Use it for bulk writes: it keeps the connection busy without flooding memory or the broker.
    /// Returns the number published. If one publish fails, the rest still finish and the first error is thrown.
    /// </summary>
    public async Task<int> PublishManyAsync(IEnumerable<(string Topic, object Payload)> messages, int maxInFlight = 64, CancellationToken cancellationToken = default, IProgress<BulkProgress>? progress = null)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (maxInFlight < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(maxInFlight), "maxInFlight must be at least 1.");
        }

        using var gate = new SemaphoreSlim(maxInFlight, maxInFlight);
        var pending = new List<Task>();
        var published = 0;
        var failed = 0;
        var total = messages is ICollection<(string Topic, object Payload)> counted ? counted.Count : -1;
        var started = DateTimeOffset.UtcNow;
        Exception? firstError = null;

        void Report() => progress?.Report(BulkProgress.Create(published, failed, total, started));

        foreach (var (topic, payload) in messages)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await gate.WaitAsync(cancellationToken);
            pending.Add(PublishOneAsync(topic, payload));

            async Task PublishOneAsync(string t, object p)
            {
                try
                {
                    await PublishAsync(t, p, cancellationToken: cancellationToken);
                    Interlocked.Increment(ref published);
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref failed);
                    Interlocked.CompareExchange(ref firstError, ex, null);
                }
                finally
                {
                    Report();
                    gate.Release();
                }
            }
        }

        await Task.WhenAll(pending);
        if (firstError is not null)
        {
            throw firstError;
        }

        return published;
    }

    /// <summary>Subscribes to a filter (MQTT wildcards <c>+</c> and <c>#</c> are supported). The handler runs for every matching message.</summary>
    public async Task SubscribeAsync(string filter, Func<MacbethMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        var scoped = ScopedTopic(filter);
        _handlers.Add((scoped, handler));
        await _client.SubscribeAsync(scoped, qos: 1, cancellationToken: cancellationToken);
    }

    /// <summary>Stops the heartbeat, announces offline, and disconnects.</summary>
    public async ValueTask DisposeAsync()
    {
        _stop.Cancel();
        try
        {
            await _client.PublishAsync(_statusTopic, Presence(_service, _instance, "offline", _tenant), qos: 1, retain: true);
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
                await _client.PublishAsync(_statusTopic, Presence(_service, _instance, "online", _tenant), qos: 1, retain: true, cancellationToken: _stop.Token);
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
            var prefix = $"tenants/{_tenant}/";
            if (!received.Topic.StartsWith(prefix, StringComparison.Ordinal))
            {
                continue;
            }

            var message = new MacbethMessage(received.Topic[prefix.Length..], received.Payload);
            foreach (var (filter, handler) in _handlers)
            {
                if (TopicMatcher.Matches(filter, received.Topic))
                {
                    await handler(message);
                }
            }
        }
    }

    private static byte[] Presence(string service, string instance, string status, string tenant) =>
        JsonSerializer.SerializeToUtf8Bytes(new
        {
            tenant,
            service,
            instance,
            status,
            lastSeenUtc = DateTimeOffset.UtcNow,
        });
}
