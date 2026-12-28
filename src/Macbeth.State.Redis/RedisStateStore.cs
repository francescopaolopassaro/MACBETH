using Macbeth.Core.State;
using StackExchange.Redis;

namespace Macbeth.State.Redis;

/// <summary>
/// Redis-backed implementation of the state services. Every key is namespaced by tenant:
/// <c>macbeth:{tenant}:presence:{device}</c>, <c>macbeth:{tenant}:dedup:{key}</c>,
/// <c>macbeth:{tenant}:rate:{key}</c>, <c>macbeth:{tenant}:shadow:{device}</c>.
/// </summary>
public sealed class RedisStateStore : IPresenceStore, IDeduplicationStore, IRateLimiter, IDeviceShadowStore
{
    private readonly IDatabase _db;

    public RedisStateStore(IConnectionMultiplexer multiplexer, int database = -1)
    {
        ArgumentNullException.ThrowIfNull(multiplexer);
        _db = multiplexer.GetDatabase(database);
    }

    public Task SetOnlineAsync(string tenantId, string deviceId, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        return _db.StringSetAsync(Key(tenantId, "presence", deviceId), "1", ttl);
    }

    public Task SetOfflineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        return _db.KeyDeleteAsync(Key(tenantId, "presence", deviceId));
    }

    public Task<bool> IsOnlineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        return _db.KeyExistsAsync(Key(tenantId, "presence", deviceId));
    }

    public Task<bool> TryMarkAsync(string tenantId, string key, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        return _db.StringSetAsync(Key(tenantId, "dedup", key), "1", ttl, When.NotExists);
    }

    public async Task<RateLimitResult> TryAcquireAsync(string tenantId, string key, long limit, TimeSpan window, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        var redisKey = Key(tenantId, "rate", key);

        var count = await _db.StringIncrementAsync(redisKey).ConfigureAwait(false);
        if (count == 1)
        {
            await _db.KeyExpireAsync(redisKey, window).ConfigureAwait(false);
        }

        var ttl = await _db.KeyTimeToLiveAsync(redisKey).ConfigureAwait(false);
        var allowed = count <= limit;
        return new RateLimitResult(allowed, count, limit, allowed ? TimeSpan.Zero : ttl ?? window);
    }

    public async Task<DeviceShadow?> GetAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        var entries = await _db.HashGetAllAsync(Key(tenantId, "shadow", deviceId)).ConfigureAwait(false);
        if (entries.Length == 0)
        {
            return null;
        }

        string? reported = null;
        string? desired = null;
        long version = 0;
        foreach (var entry in entries)
        {
            switch (entry.Name.ToString())
            {
                case "reported":
                    reported = entry.Value;
                    break;
                case "desired":
                    desired = entry.Value;
                    break;
                case "version":
                    version = (long)entry.Value;
                    break;
            }
        }

        return new DeviceShadow(deviceId, reported, desired, version);
    }

    public async Task<DeviceShadow> UpdateReportedAsync(string tenantId, string deviceId, string reportedJson, CancellationToken cancellationToken = default)
    {
        var key = Key(tenantId, "shadow", deviceId);
        await _db.HashSetAsync(key, "reported", reportedJson).ConfigureAwait(false);
        var version = await _db.HashIncrementAsync(key, "version").ConfigureAwait(false);
        return (await GetAsync(tenantId, deviceId, cancellationToken).ConfigureAwait(false))! with { Version = version };
    }

    public async Task<DeviceShadow> UpdateDesiredAsync(string tenantId, string deviceId, string desiredJson, CancellationToken cancellationToken = default)
    {
        var key = Key(tenantId, "shadow", deviceId);
        await _db.HashSetAsync(key, "desired", desiredJson).ConfigureAwait(false);
        var version = await _db.HashIncrementAsync(key, "version").ConfigureAwait(false);
        return (await GetAsync(tenantId, deviceId, cancellationToken).ConfigureAwait(false))! with { Version = version };
    }

    private static string Key(string tenantId, string kind, string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return $"macbeth:{tenantId}:{kind}:{name}";
    }
}
