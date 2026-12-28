using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

namespace Macbeth.Aspire.Client;

/// <summary>Registers MACBETH client options and health checks in an application host.</summary>
public static class MacbethClientBuilderExtensions
{
    /// <summary>
    /// Binds <see cref="MacbethClientOptions"/> from the connection string <paramref name="connectionName"/>
    /// (injected by Aspire via <c>WithReference</c>) and adds a <c>macbeth</c> health check.
    /// </summary>
    public static IHostApplicationBuilder AddMacbethClient(
        this IHostApplicationBuilder builder,
        string connectionName = "macbeth",
        Action<MacbethClientOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

        var connectionString = builder.Configuration.GetConnectionString(connectionName);

        var options = builder.Services.AddOptions<MacbethClientOptions>();
        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            options.Configure(o => o.Endpoint = new Uri(connectionString));
        }

        if (configure is not null)
        {
            options.Configure(configure);
        }

        options.Validate(o => o.Endpoint.IsAbsoluteUri, "MACBETH endpoint must be an absolute URI.")
               .ValidateOnStart();

        builder.Services.AddHealthChecks()
            .AddCheck<MacbethHealthCheck>(connectionName, tags: ["macbeth"]);

        return builder;
    }
}
