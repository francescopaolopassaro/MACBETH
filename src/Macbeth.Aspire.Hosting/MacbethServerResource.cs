using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>
/// AppHost resource for a MACBETH server, run as a container from the image built by <c>docker/Dockerfile.server</c>.
/// </summary>
public sealed class MacbethServerResource(string name) : ContainerResource(name)
{
    /// <summary>Name of the MQTT endpoint (container port 1883).</summary>
    public const string MqttEndpointName = "mqtt";

    /// <summary>Name of the HTTP endpoint for the Control Plane API (container port 8080).</summary>
    public const string HttpEndpointName = "http";

    public EndpointReference MqttEndpoint => new(this, MqttEndpointName);

    public EndpointReference HttpEndpoint => new(this, HttpEndpointName);
}
