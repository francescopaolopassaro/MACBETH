using System.Text;
using System.Text.Json;
using Macbeth.Delivery;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

/// <summary>
/// Live microservices, read from the retained presence messages that <c>Macbeth.Sdk</c> publishes
/// (<c>services/{service}/{instance}/status</c>). An instance is live when it is online and was seen recently.
/// </summary>
public static class MacbethServiceEndpoints
{
    public static readonly TimeSpan LiveWindow = TimeSpan.FromSeconds(30);

    public sealed record ServiceInstance(string Tenant, string Service, string Instance, string Status, DateTimeOffset LastSeenUtc, bool Live);

    public static IReadOnlyList<ServiceInstance> ReadInstances(MacbethBroker broker, DateTimeOffset now)
    {
        var instances = new List<ServiceInstance>();
        foreach (var envelope in broker.GetRetained("tenants/+/services/+/+/status"))
        {
            try
            {
                using var doc = JsonDocument.Parse(envelope.Payload);
                var root = doc.RootElement;
                var status = root.GetProperty("status").GetString() ?? "unknown";
                var lastSeen = root.GetProperty("lastSeenUtc").GetDateTimeOffset();
                var live = status == "online" && now - lastSeen <= LiveWindow;
                instances.Add(new ServiceInstance(
                    root.TryGetProperty("tenant", out var tenant) ? tenant.GetString() ?? "default" : "default",
                    root.GetProperty("service").GetString() ?? string.Empty,
                    root.GetProperty("instance").GetString() ?? string.Empty,
                    status, lastSeen, live));
            }
            catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
            {
                // A malformed presence message is skipped, not fatal.
            }
        }

        return instances.OrderBy(i => i.Service, StringComparer.Ordinal).ThenBy(i => i.Instance, StringComparer.Ordinal).ToList();
    }

    public static RouteGroupBuilder MapMacbethServices(this RouteGroupBuilder api)
    {
        api.MapGet("/services", ([FromServices] MacbethBroker broker, string? tenant) =>
        {
            var instances = ReadInstances(broker, DateTimeOffset.UtcNow)
                .Where(i => tenant is null || i.Tenant == tenant)
                .ToList();
            var services = instances.GroupBy(i => i.Tenant + "/" + i.Service, StringComparer.Ordinal).Select(g => new
            {
                tenant = g.First().Tenant,
                service = g.First().Service,
                liveInstances = g.Count(i => i.Live),
                instances = g,
            });
            return Results.Ok(services);
        });
        return api;
    }
}
