namespace Macbeth.Aspire.Client;

/// <summary>Options for connecting an application to a MACBETH server.</summary>
public sealed class MacbethClientOptions
{
    /// <summary>
    /// Broker endpoint. Aspire injects it from the connection string, e.g. <c>mqtt://host:1883</c>.
    /// </summary>
    public Uri Endpoint { get; set; } = new("mqtt://localhost:1883");

    /// <summary>Tenant used to isolate topics and ACLs.</summary>
    public string TenantId { get; set; } = "default";

    /// <summary>Timeout for the TCP reachability probe used by the health check.</summary>
    public TimeSpan HealthCheckTimeout { get; set; } = TimeSpan.FromSeconds(3);
}
