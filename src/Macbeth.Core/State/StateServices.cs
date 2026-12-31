namespace Macbeth.Core.State;

/// <summary>Tracks which devices are online. Entries expire after a TTL unless refreshed.</summary>
public interface IPresenceStore
{
    Task SetOnlineAsync(string tenantId, string deviceId, TimeSpan ttl, CancellationToken cancellationToken = default);

    Task SetOfflineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default);

    Task<bool> IsOnlineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default);
}

/// <summary>Idempotency: records a key once within a TTL window.</summary>
public interface IDeduplicationStore
{
    /// <summary>Returns true when the key was not seen before (and is now recorded), false for a duplicate.</summary>
    Task<bool> TryMarkAsync(string tenantId, string key, TimeSpan ttl, CancellationToken cancellationToken = default);
}

/// <summary>Result of a rate-limit check.</summary>
public readonly record struct RateLimitResult(bool Allowed, long Count, long Limit, TimeSpan RetryAfter);

/// <summary>Fixed-window rate limiter.</summary>
public interface IRateLimiter
{
    Task<RateLimitResult> TryAcquireAsync(string tenantId, string key, long limit, TimeSpan window, CancellationToken cancellationToken = default);
}

/// <summary>Device shadow (digital twin): last reported and desired state, both JSON documents.</summary>
public sealed record DeviceShadow(string DeviceId, string? ReportedJson, string? DesiredJson, long Version);

public interface IDeviceShadowStore
{
    Task<DeviceShadow?> GetAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default);

    /// <summary>Replaces the reported document and increments the version.</summary>
    Task<DeviceShadow> UpdateReportedAsync(string tenantId, string deviceId, string reportedJson, CancellationToken cancellationToken = default);

    /// <summary>Replaces the desired document and increments the version.</summary>
    Task<DeviceShadow> UpdateDesiredAsync(string tenantId, string deviceId, string desiredJson, CancellationToken cancellationToken = default);
}

/// <summary>Who holds a lock, and the fencing token of that acquisition.</summary>
public sealed record LockInfo(string Owner, long Token);

/// <summary>
/// Locks with a time limit, shared by whoever uses the same store. A lock is a lease: it ends by itself, so a holder
/// that stalls can lose it without knowing. The token grows with every new acquisition: pass it to the resource you
/// protect and have it refuse a token lower than one it has already seen.
/// </summary>
public interface ILockStore
{
    /// <summary>The token when the lock is now held by <paramref name="owner"/> (taking it, or renewing it with the same token); null when another has it.</summary>
    Task<long?> TryLockAsync(string tenantId, string name, string owner, TimeSpan ttl, CancellationToken cancellationToken = default);

    /// <summary>False when <paramref name="owner"/> does not hold the lock.</summary>
    Task<bool> UnlockAsync(string tenantId, string name, string owner, CancellationToken cancellationToken = default);

    Task<LockInfo?> GetLockAsync(string tenantId, string name, CancellationToken cancellationToken = default);
}
