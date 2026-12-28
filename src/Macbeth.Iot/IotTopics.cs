using Macbeth.Core;

namespace Macbeth.Iot;

/// <summary>
/// Topic conventions for devices. Every device lives under <c>devices/{tenant}/{device}/</c>:
/// <list type="bullet">
/// <item><description><c>telemetry</c>: device to cloud, appended to the log.</description></item>
/// <item><description><c>commands</c>: cloud to device, one-off instructions.</description></item>
/// <item><description><c>shadow/desired</c>: cloud to device, retained, delivered again on reconnect.</description></item>
/// <item><description><c>shadow/reported</c>: device to cloud, current state.</description></item>
/// <item><description><c>status</c>: <c>online</c> or <c>offline</c>. Also used as last-will.</description></item>
/// </list>
/// </summary>
public static class IotTopics
{
    public const string Root = "devices";

    public static string Telemetry(string tenant, string device) => Build(tenant, device, "telemetry");

    public static string Commands(string tenant, string device) => Build(tenant, device, "commands");

    public static string ShadowDesired(string tenant, string device) => Build(tenant, device, "shadow", "desired");

    public static string ShadowReported(string tenant, string device) => Build(tenant, device, "shadow", "reported");

    public static string Status(string tenant, string device) => Build(tenant, device, "status");

    /// <summary>Subscription filter that matches the status topic of every device.</summary>
    public const string AllStatusFilter = "devices/+/+/status";

    /// <summary>Tries to split a status topic into tenant and device.</summary>
    public static bool TryParseStatus(string topic, out string tenant, out string device)
    {
        tenant = string.Empty;
        device = string.Empty;
        var parts = topic.Split('/');
        if (parts.Length != 4 || parts[0] != Root || parts[3] != "status")
        {
            return false;
        }

        tenant = parts[1];
        device = parts[2];
        return true;
    }

    private static string Build(string tenant, string device, params string[] suffix)
    {
        ValidateSegment(tenant, nameof(tenant));
        ValidateSegment(device, nameof(device));
        return string.Join('/', [Root, tenant, device, .. suffix]);
    }

    private static void ValidateSegment(string value, string paramName)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Contains('/') || value.Contains('+') || value.Contains('#'))
        {
            throw new ArgumentException("Tenant and device identifiers must not be empty and must not contain '/', '+' or '#'.", paramName);
        }
    }
}
