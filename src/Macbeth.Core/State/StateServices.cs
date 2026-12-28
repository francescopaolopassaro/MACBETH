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
