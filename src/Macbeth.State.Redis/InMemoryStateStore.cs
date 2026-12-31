using System.Collections.Concurrent;
using Macbeth.Core.State;

namespace Macbeth.State.Redis;

/// <summary>
/// In-process implementation of every state service. Used by tests, local development and single-node deployments
/// that do not need state to survive a restart.
/// </summary>
public sealed class InMemoryStateStore : IPresenceStore, IDeduplicationStore, IRateLimiter, IDeviceShadowStore, ILockStore
{
    private readonly TimeProvider _time;
    private readonly ConcurrentDictionary<string, DateTimeOffset> _presence = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _dedup = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, (long Count, DateTimeOffset WindowEnd)> _rate = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DeviceShadow> _shadows = new(StringComparer.Ordinal);
    private readonly object _shadowGate = new();
    private readonly Dictionary<(string Tenant, string Name), (string Owner, long Token, DateTimeOffset Until)> _locks = [];
    // Started from the clock, so that tokens go on growing after a restart.
    private long _token;

    public InMemoryStateStore(TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
    }

    public Task SetOnlineAsync(string tenantId, string deviceId, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        _presence[Key(tenantId, deviceId)] = _time.GetUtcNow() + ttl;
        return Task.CompletedTask;
    }

    public Task SetOfflineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        _presence.TryRemove(Key(tenantId, deviceId), out _);
        return Task.CompletedTask;
    }

    public Task<bool> IsOnlineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        var online = _presence.TryGetValue(Key(tenantId, deviceId), out var expiresAt) && expiresAt > _time.GetUtcNow();
        return Task.FromResult(online);
    }

    public Task<bool> TryMarkAsync(string tenantId, string key, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        var now = _time.GetUtcNow();
        var fullKey = Key(tenantId, key);
        var marked = true;

        _dedup.AddOrUpdate(
            fullKey,
            _ => now + ttl,
            (_, existing) =>
            {
                if (existing > now)
                {
                    marked = false;
                    return existing;
                }

                return now + ttl;
            });

        return Task.FromResult(marked);
    }

    public Task<RateLimitResult> TryAcquireAsync(string tenantId, string key, long limit, TimeSpan window, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        var now = _time.GetUtcNow();
        var result = default(RateLimitResult);

        _rate.AddOrUpdate(
            Key(tenantId, key),
            _ => (1, now + window),
            (_, current) =>
            {
                var state = current.WindowEnd <= now ? (0L, now + window) : current;
                return (state.Item1 + 1, state.Item2);
            });

        var entry = _rate[Key(tenantId, key)];
        var allowed = entry.Count <= limit;
        result = new RateLimitResult(allowed, entry.Count, limit, allowed ? TimeSpan.Zero : entry.WindowEnd - now);
        return Task.FromResult(result);
    }

    public Task<DeviceShadow?> GetAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default)
    {
        _shadows.TryGetValue(Key(tenantId, deviceId), out var shadow);
        return Task.FromResult(shadow);
    }

    public Task<DeviceShadow> UpdateReportedAsync(string tenantId, string deviceId, string reportedJson, CancellationToken cancellationToken = default)
    {
        return Update(tenantId, deviceId, reported: reportedJson, desired: null);
    }

    public Task<DeviceShadow> UpdateDesiredAsync(string tenantId, string deviceId, string desiredJson, CancellationToken cancellationToken = default)
    {
        return Update(tenantId, deviceId, reported: null, desired: desiredJson);
    }

    private Task<DeviceShadow> Update(string tenantId, string deviceId, string? reported, string? desired)
    {
        lock (_shadowGate)
        {
            var key = Key(tenantId, deviceId);
            _shadows.TryGetValue(key, out var current);
            var updated = new DeviceShadow(
                deviceId,
                reported ?? current?.ReportedJson,
                desired ?? current?.DesiredJson,
                (current?.Version ?? 0) + 1);
            _shadows[key] = updated;
            return Task.FromResult(updated);
        }
    }

    public Task<long?> TryLockAsync(string tenantId, string name, string owner, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        lock (_locks)
        {
            var now = _time.GetUtcNow();
            var held = _locks.TryGetValue((tenantId, name), out var current) && current.Until > now;
            if (held && current.Owner != owner) return Task.FromResult<long?>(null);
            var token = held ? current.Token : _token = Math.Max(_token + 1, now.ToUnixTimeMilliseconds());
            _locks[(tenantId, name)] = (owner, token, now + ttl);
            return Task.FromResult<long?>(token);
        }
    }

    public Task<bool> UnlockAsync(string tenantId, string name, string owner, CancellationToken cancellationToken = default)
    {
        lock (_locks)
        {
            var mine = _locks.TryGetValue((tenantId, name), out var current) && current.Until > _time.GetUtcNow() && current.Owner == owner;
            if (mine) _locks.Remove((tenantId, name));
            return Task.FromResult(mine);
        }
    }

    public Task<LockInfo?> GetLockAsync(string tenantId, string name, CancellationToken cancellationToken = default)
    {
        lock (_locks)
        {
            return Task.FromResult(_locks.TryGetValue((tenantId, name), out var current) && current.Until > _time.GetUtcNow()
                ? new LockInfo(current.Owner, current.Token)
                : null);
        }
    }

    private static string Key(string tenantId, string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        return tenantId + "\u001f" + name;
    }
}
