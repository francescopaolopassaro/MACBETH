using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>Extension methods to add MACBETH to an Aspire AppHost.</summary>
public static class MacbethBuilderExtensions
{
    /// <summary>Default container image name, matching the local build of <c>docker/Dockerfile.server</c>.</summary>
    public const string DefaultImage = "macbeth/server";

    /// <summary>Default container image tag.</summary>
    public const string DefaultTag = "latest";

    /// <summary>
    /// Adds a MACBETH server to the AppHost.
    /// Connect state storage with <c>WithReference(redis)</c> on the returned builder when Redis is used.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">Resource name shown in the Aspire dashboard.</param>
    /// <param name="mqttPort">Host port for MQTT; <c>null</c> lets Aspire choose.</param>
    /// <param name="httpPort">Host port for the Control Plane API; <c>null</c> lets Aspire choose.</param>
    public static IResourceBuilder<MacbethServerResource> AddMacbethServer(
        this IDistributedApplicationBuilder builder,
        string name,
        int? mqttPort = null,
        int? httpPort = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var resource = new MacbethServerResource(name);

        return builder.AddResource(resource)
            .WithImage(DefaultImage, DefaultTag)
            .WithEndpoint(
                name: MacbethServerResource.MqttEndpointName,
                port: mqttPort,
                targetPort: 1883,
                scheme: "mqtt")
            .WithEndpoint(
                name: MacbethServerResource.HttpEndpointName,
                port: httpPort,
                targetPort: 8080,
                scheme: "http");
    }
}
