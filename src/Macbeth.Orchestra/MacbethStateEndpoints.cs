using Macbeth.Core.State;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Orchestra;

public sealed record PresenceRequest(string Tenant, int? TtlSeconds);

public sealed record DedupRequest(string Tenant, string Key, int? TtlSeconds);

public sealed record RateLimitRequest(string Tenant, string Key, long Limit, int WindowSeconds);

public sealed record ShadowRequest(string Tenant, string Json);

[method: System.Text.Json.Serialization.JsonConstructor]
public sealed record LockRequest(string Tenant, string Owner, int? TtlSeconds, int? WaitMs = null)
{
    // The signatures of 0.2.1, kept for code compiled against it.
    public LockRequest(string Tenant, string Owner, int? TtlSeconds) : this(Tenant, Owner, TtlSeconds, null)
    {
    }

    public void Deconstruct(out string tenant, out string owner, out int? ttlSeconds) => (tenant, owner, ttlSeconds) = (Tenant, Owner, TtlSeconds);
}

/// <summary>Presence, deduplication, rate limiting, device shadow and distributed locks over HTTP.</summary>
public static class MacbethStateEndpoints
{
    public static IEndpointRouteBuilder MapMacbethState(this IEndpointRouteBuilder app, string prefix = "/api/v1/state")
    {
        var state = app.MapGroup(prefix);
        state.AddEndpointFilter(MacbethAuthFilter.AuthorizeAsync);

        state.MapPost("/presence/{device}", async (IPresenceStore presence, string device, PresenceRequest request) =>
        {
            await presence.SetOnlineAsync(request.Tenant, device, TimeSpan.FromSeconds(request.TtlSeconds ?? 60));
            return Results.Ok(new { device, online = true });
        });

        state.MapDelete("/presence/{device}", async (IPresenceStore presence, string device, string tenant) =>
        {
            await presence.SetOfflineAsync(tenant, device);
            return Results.Ok(new { device, online = false });
        });

        state.MapGet("/presence/{device}", async (IPresenceStore presence, string device, string tenant) =>
            Results.Ok(new { device, online = await presence.IsOnlineAsync(tenant, device) }));

        state.MapPost("/dedup", async (IDeduplicationStore dedup, DedupRequest request) =>
            Results.Ok(new { first = await dedup.TryMarkAsync(request.Tenant, request.Key, TimeSpan.FromSeconds(request.TtlSeconds ?? 300)) }));

        state.MapPost("/ratelimit", async (IRateLimiter limiter, RateLimitRequest request) =>
        {
            var result = await limiter.TryAcquireAsync(request.Tenant, request.Key, request.Limit, TimeSpan.FromSeconds(request.WindowSeconds));
            return result.Allowed
                ? Results.Ok(result)
                : Results.StatusCode(StatusCodes.Status429TooManyRequests);
        });

        state.MapGet("/shadow/{device}", async (IDeviceShadowStore shadows, string device, string tenant) =>
        {
            var shadow = await shadows.GetAsync(tenant, device);
            return shadow is null ? Results.NotFound(new { error = $"No shadow for device '{device}'." }) : Results.Ok(shadow);
        });

        state.MapPut("/shadow/{device}/reported", async (IDeviceShadowStore shadows, string device, ShadowRequest request) =>
            Results.Ok(await shadows.UpdateReportedAsync(request.Tenant, device, request.Json)));

        state.MapPut("/shadow/{device}/desired", async (IDeviceShadowStore shadows, string device, ShadowRequest request) =>
            Results.Ok(await shadows.UpdateDesiredAsync(request.Tenant, device, request.Json)));

        // The store is looked up at each call. A cluster without a database keeps the locks in its log: ask the leader.
        state.MapPost("/locks/{name}", async (HttpContext http, string name, LockRequest request) =>
        {
            var ttl = request.TtlSeconds ?? 30;
            var wait = TimeSpan.FromMilliseconds(request.WaitMs ?? 0);
            if (Blank(name, request.Tenant, request.Owner) || ttl is < 1 or > 315_360_000 || wait < TimeSpan.Zero || wait > LockWaiting.MaxWait) return BadLock();
            if (http.RequestServices.GetService<ILockStore>() is not { } locks) return NoLocks();
            return await OnLeaderAsync(async () => await locks.LockAsync(request.Tenant, name, request.Owner, TimeSpan.FromSeconds(ttl), wait, http.RequestAborted) is { } token
                ? Results.Ok(new { name, acquired = true, owner = request.Owner, token })
                : Results.Json(new { name, acquired = false }, statusCode: StatusCodes.Status409Conflict));
        });

        state.MapDelete("/locks/{name}", async (HttpContext http, string name, string tenant, string owner) =>
        {
            if (Blank(name, tenant, owner)) return BadLock();
            if (http.RequestServices.GetService<ILockStore>() is not { } locks) return NoLocks();
            return await OnLeaderAsync(async () =>
            {
                var released = await locks.UnlockAsync(tenant, name, owner);
                return Results.Json(new { name, released }, statusCode: released ? StatusCodes.Status200OK : StatusCodes.Status409Conflict);
            });
        });

        state.MapGet("/locks/{name}", async (HttpContext http, string name, string tenant) =>
        {
            if (Blank(name, tenant)) return BadLock();
            if (http.RequestServices.GetService<ILockStore>() is not { } locks) return NoLocks();
            return await OnLeaderAsync(async () =>
            {
                var holder = await locks.GetLockAsync(tenant, name);
                return Results.Ok(new { name, held = holder is not null, owner = holder?.Owner, token = holder?.Token });
            });
        });

        return app;
    }

    private static bool Blank(params string?[] values) => values.Any(string.IsNullOrWhiteSpace);

    private static IResult BadLock() => Results.BadRequest(new { error = "A lock needs a name, a tenant, an owner and a ttlSeconds of 1 or more." });

    private static IResult NoLocks() => Results.Json(new { error = "There is no lock store." }, statusCode: StatusCodes.Status503ServiceUnavailable);

    private static async Task<IResult> OnLeaderAsync(Func<Task<IResult>> call)
    {
        try
        {
            return await call();
        }
        catch (Exception ex) when (ex is Delivery.Replication.NotLeaderException or TimeoutException or NotSupportedException)
        {
            return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
