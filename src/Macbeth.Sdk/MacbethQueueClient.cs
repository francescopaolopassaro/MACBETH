using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Macbeth.Sdk;

/// <summary>A message leased from a queue. Ack it when done, or nack it to retry later.</summary>
public sealed record QueueLease(string Token, long Offset, string Topic, string Payload, string? Key, int Attempt, long ExpiresAtMs)
{
    public T? Json<T>() => JsonSerializer.Deserialize<T>(Payload, MacbethJson.Options);
}

/// <summary>
/// Client for MACBETH queues over the Orchestra HTTP API. Work queues need at-least-once delivery:
/// a leased message comes back if it is not acknowledged before the lease expires.
/// </summary>
public sealed class MacbethQueueClient : IDisposable
{
    private readonly HttpClient _http;

    public MacbethQueueClient(string baseUrl, string apiKey, HttpClient? http = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseUrl);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        _http = http ?? new HttpClient();
        _http.BaseAddress ??= new Uri(baseUrl.TrimEnd('/') + "/");
        _http.DefaultRequestHeaders.Remove("X-Api-Key");
        _http.DefaultRequestHeaders.Add("X-Api-Key", apiKey);
    }

    /// <summary>Creates a queue fed by the routing rules, if it does not exist yet. Max deliveries is the number of tries before the dead-letter queue.</summary>
    public async Task CreateAsync(string name, int maxDeliveries = 5, int leaseSeconds = 30, CancellationToken ct = default)
    {
        var response = await _http.PostAsJsonAsync("api/v1/queues", new { name, rules = (object?)null, maxDeliveries, leaseSeconds }, ct);
        response.EnsureSuccessStatusCode();
    }

    /// <summary>Adds a message to a queue. Returns the broker offset.</summary>
    public async Task<long> EnqueueAsync(string topic, object payload, string? key = null, CancellationToken ct = default)
    {
        var body = payload as string ?? JsonSerializer.Serialize(payload);
        var response = await _http.PostAsJsonAsync("api/v1/messages", new { topic, payload = body, key, retain = false }, ct);
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        return doc.RootElement.GetProperty("offset").GetInt64();
    }

    /// <summary>Leases up to <paramref name="max"/> messages. They stay hidden from other workers until acked or the lease expires.</summary>
    public async Task<IReadOnlyList<QueueLease>> DequeueAsync(string queue, int max = 1, int? leaseSeconds = null, CancellationToken ct = default)
    {
        var lease = leaseSeconds.HasValue ? $"&leaseSeconds={leaseSeconds.Value}" : string.Empty;
        var response = await _http.PostAsync($"api/v1/queues/{Uri.EscapeDataString(queue)}/dequeue?max={max}{lease}", null, ct);
        response.EnsureSuccessStatusCode();
        var items = await response.Content.ReadFromJsonAsync<List<LeaseDto>>(cancellationToken: ct) ?? [];
        return items.Select(i => new QueueLease(i.Token, i.Offset, i.Topic, i.Payload, i.Key, i.Attempt, i.ExpiresAtMs)).ToList();
    }

    /// <summary>Confirms a message was processed. Returns false when the lease is unknown or already expired.</summary>
    public async Task<bool> AckAsync(string queue, string token, CancellationToken ct = default)
    {
        var response = await _http.PostAsJsonAsync($"api/v1/queues/{Uri.EscapeDataString(queue)}/ack", new { token }, ct);
        response.EnsureSuccessStatusCode();
        return (await ReadFlag(response, "acked", ct));
    }

    /// <summary>Gives a message back for another try after <paramref name="delaySeconds"/>.</summary>
    public async Task<bool> NackAsync(string queue, string token, int delaySeconds = 0, CancellationToken ct = default)
    {
        var response = await _http.PostAsJsonAsync($"api/v1/queues/{Uri.EscapeDataString(queue)}/nack", new { token, delaySeconds }, ct);
        response.EnsureSuccessStatusCode();
        return await ReadFlag(response, "nacked", ct);
    }

    /// <summary>Counts of ready, leased and dead-lettered messages.</summary>
    public async Task<JsonElement> StatsAsync(string queue, CancellationToken ct = default)
    {
        var response = await _http.GetAsync($"api/v1/queues/{Uri.EscapeDataString(queue)}/stats", ct);
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        return doc.RootElement.Clone();
    }

    /// <summary>Moves dead-lettered messages back to the queue. Returns how many were replayed.</summary>
    public async Task<int> ReplayDeadLettersAsync(string queue, int max = 100, CancellationToken ct = default)
    {
        var response = await _http.PostAsync($"api/v1/queues/{Uri.EscapeDataString(queue)}/dlq/replay?max={max}", null, ct);
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        return doc.RootElement.TryGetProperty("replayed", out var r) ? r.GetInt32() : 0;
    }

    private static async Task<bool> ReadFlag(HttpResponseMessage response, string property, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        return doc.RootElement.TryGetProperty(property, out var v) && v.GetBoolean();
    }

    public void Dispose() => _http.Dispose();

    private sealed record LeaseDto(
        [property: JsonPropertyName("token")] string Token,
        [property: JsonPropertyName("offset")] long Offset,
        [property: JsonPropertyName("topic")] string Topic,
        [property: JsonPropertyName("payload")] string Payload,
        [property: JsonPropertyName("key")] string? Key,
        [property: JsonPropertyName("attempt")] int Attempt,
        [property: JsonPropertyName("expiresAtMs")] long ExpiresAtMs);
}
