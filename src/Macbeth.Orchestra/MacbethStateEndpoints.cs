using Macbeth.Core.State;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

public sealed record PresenceRequest(string Tenant, int? TtlSeconds);

public sealed record DedupRequest(string Tenant, string Key, int? TtlSeconds);

public sealed record RateLimitRequest(string Tenant, string Key, long Limit, int WindowSeconds);

public sealed record ShadowRequest(string Tenant, string Json);

/// <summary>Presence, deduplication, rate limiting and device shadow over HTTP.</summary>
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

        return app;
    }
}
