using Macbeth.Core.State;
using StackExchange.Redis;

namespace Macbeth.State.Redis;

/// <summary>
/// Redis-backed implementation of the state services. Every key is namespaced by tenant:
/// <c>macbeth:{tenant}:presence:{device}</c>, <c>macbeth:{tenant}:dedup:{key}</c>,
/// <c>macbeth:{tenant}:rate:{key}</c>, <c>macbeth:{tenant}:shadow:{device}</c>,
/// <c>macbeth:{tenant}:lock:{name}</c> (holding <c>token|owner</c>) and <c>macbeth:{tenant}:fence:{name}</c> (the last token).
/// </summary>
public sealed class RedisStateStore : IPresenceStore, IDeduplicationStore, IRateLimiter, IDeviceShadowStore, ILockStore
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

    // The same two scripts as the Rust server.
    private const string LockScript =
        "local v = redis.call('GET', KEYS[1]) "
        + "if v then local i = string.find(v, '|', 1, true) "
        + "if string.sub(v, i + 1) ~= ARGV[1] then return 0 end "
        + "redis.call('PEXPIRE', KEYS[1], ARGV[2]) return tonumber(string.sub(v, 1, i - 1)) end "
        + "local t = redis.call('INCR', KEYS[2]) "
        + "redis.call('SET', KEYS[1], t .. '|' .. ARGV[1], 'PX', ARGV[2]) return t";

    private const string UnlockScript =
        "local v = redis.call('GET', KEYS[1]) "
        + "if not v then return 0 end "
        + "if string.sub(v, string.find(v, '|', 1, true) + 1) ~= ARGV[1] then return 0 end "
        + "redis.call('DEL', KEYS[1]) return 1";

    public async Task<long?> TryLockAsync(string tenantId, string name, string owner, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        var token = (long)await _db.ScriptEvaluateAsync(LockScript,
            [Key(tenantId, "lock", name), Key(tenantId, "fence", name)],
            [owner, Math.Max(1, (long)ttl.TotalMilliseconds)]).ConfigureAwait(false);
        return token == 0 ? null : token;
    }

    public async Task<bool> UnlockAsync(string tenantId, string name, string owner, CancellationToken cancellationToken = default) =>
        (long)await _db.ScriptEvaluateAsync(UnlockScript, [Key(tenantId, "lock", name)], [owner]).ConfigureAwait(false) == 1;

    public async Task<LockInfo?> GetLockAsync(string tenantId, string name, CancellationToken cancellationToken = default)
    {
        var value = (string?)await _db.StringGetAsync(Key(tenantId, "lock", name)).ConfigureAwait(false);
        if (value is null) return null;
        var at = value.IndexOf('|', StringComparison.Ordinal);
        return new LockInfo(value[(at + 1)..], long.Parse(value.AsSpan(0, at), System.Globalization.CultureInfo.InvariantCulture));
    }

    private static string Key(string tenantId, string kind, string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return $"macbeth:{tenantId}:{kind}:{name}";
    }
}
