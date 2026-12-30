using Aspire.Hosting;
using Microsoft.Extensions.Logging;
using Aspire.Hosting.ApplicationModel;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Aspire.Hosting;

/// <summary>Extension methods to add MACBETH to an Aspire AppHost.</summary>
public static class MacbethBuilderExtensions
{
    /// <summary>Default container image name, matching the local build of <c>docker/Dockerfile.server</c>.</summary>
    public const string DefaultImage = "digitalsolutionsdotit/macbeth-server";

    /// <summary>Default container image tag.</summary>
    public const string DefaultTag = "0.2.0";

    /// <summary>
    /// Adds MACBETH to the AppHost in one line, without a server, an image or Docker: the broker runs inside the
    /// AppHost process, on loopback, with MQTT and the HTTP API. For development and tests.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">Resource name; also the name of the connection string.</param>
    /// <param name="mqttPort">MQTT port; <c>null</c> picks a free one.</param>
    /// <param name="httpPort">HTTP API port; <c>null</c> picks a free one.</param>
    /// <param name="dataDirectory">Where messages are kept; default <c>.macbeth/&lt;name&gt;</c> in the AppHost folder.</param>
    public static IResourceBuilder<MacbethResource> AddMacbeth(
        this IDistributedApplicationBuilder builder,
        string name = "macbeth",
        int? mqttPort = null,
        int? httpPort = null,
        string? dataDirectory = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var resource = new MacbethResource(name, mqttPort ?? FreePort(), httpPort ?? FreePort(),
            "mbk_" + Convert.ToHexString(RandomNumberGenerator.GetBytes(24)));
        var directory = Path.GetFullPath(dataDirectory ?? Path.Combine(".macbeth", name), builder.AppHostDirectory);
        // A keyed singleton, so that the host disposes the broker when the AppHost stops.
        builder.Services.AddKeyedSingleton(name, (_, _) => new EmbeddedMacbeth(directory));

        return builder.AddResource(resource)
            .WithInitialState(new CustomResourceSnapshot { ResourceType = "Macbeth", State = KnownResourceStates.Starting, Properties = [] })
            .ExcludeFromManifest()
            .OnInitializeResource(async (macbeth, e, ct) =>
            {
                try
                {
                    await e.Eventing.PublishAsync(new BeforeResourceStartedEvent(macbeth, e.Services), ct);
                    await e.Services.GetRequiredKeyedService<EmbeddedMacbeth>(macbeth.Name).StartAsync(macbeth, ct);
                    await e.Eventing.PublishAsync(new ConnectionStringAvailableEvent(macbeth, e.Services), ct);
                    await e.Notifications.PublishUpdateAsync(macbeth, s => s with
                    {
                        State = KnownResourceStates.Running,
                        Urls = [new UrlSnapshot("http", macbeth.HttpUrl + "/api/v1/health", false)],
                    });
                }
                catch (Exception ex)
                {
                    e.Logger.LogError(ex, "MACBETH did not start.");
                    await e.Notifications.PublishUpdateAsync(macbeth, s => s with { State = KnownResourceStates.FailedToStart });
                }
            });
    }

    internal static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>
    /// Adds the MACBETH .NET server as a Docker container. In the repository the image is built from
    /// <c>docker/Dockerfile.server</c>; elsewhere the published image <c>digitalsolutionsdotit/macbeth-server</c> is pulled.
    /// The HTTP API key and the MQTT password are generated at each start; data is kept in a Docker volume.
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

        var resource = new MacbethServerResource(name,
            "mbk_" + Convert.ToHexString(RandomNumberGenerator.GetBytes(24)),
            Convert.ToHexString(RandomNumberGenerator.GetBytes(24)));

        var server = builder.AddResource(resource)
            .WithImage(DefaultImage, DefaultTag)
            .WithEndpoint(name: MacbethServerResource.MqttEndpointName, port: mqttPort, targetPort: 1883, scheme: "tcp")
            .WithHttpEndpoint(name: MacbethServerResource.HttpEndpointName, port: httpPort, targetPort: 8080)
            .WithHttpHealthCheck("/api/v1/health", endpointName: MacbethServerResource.HttpEndpointName)
            .WithVolume($"{name}-data", "/data")
            .WithEnvironment("Macbeth__Orchestra__AdminKey", resource.ApiKey)
            .WithEnvironment("Macbeth__Mqtt__Username", MacbethServerResource.MqttUser)
            .WithEnvironment("Macbeth__Mqtt__Password", resource.MqttPassword);

        for (var folder = new DirectoryInfo(builder.AppHostDirectory); folder is not null; folder = folder.Parent)
        {
            if (File.Exists(Path.Combine(folder.FullName, "docker", "Dockerfile.server")))
            {
                return server.WithDockerfile(folder.FullName, "docker/Dockerfile.server");
            }
        }

        return server;
    }
}
