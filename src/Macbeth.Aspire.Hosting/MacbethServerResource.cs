using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>A MACBETH .NET server run by the AppHost as a Docker container, with generated credentials.</summary>
public sealed class MacbethServerResource(string name, string apiKey, string mqttPassword) : ContainerResource(name), IMacbethResource
{
    /// <summary>Name of the MQTT endpoint (container port 1883).</summary>
    public const string MqttEndpointName = "mqtt";

    /// <summary>Name of the HTTP endpoint for the Control Plane API (container port 8080).</summary>
    public const string HttpEndpointName = "http";

    public const string MqttUser = "aspire";

    /// <summary>Admin key of the HTTP API, generated at each start.</summary>
    public string ApiKey { get; } = apiKey;

    public string MqttPassword { get; } = mqttPassword;

    public EndpointReference MqttEndpoint => new(this, MqttEndpointName);

    public EndpointReference HttpEndpoint => new(this, HttpEndpointName);

    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"mqtt://{MqttEndpoint.Property(EndpointProperty.Host)}:{MqttEndpoint.Property(EndpointProperty.Port)}");

    public void ConfigureClient(IDictionary<string, object> environment)
    {
        environment["MACBETH_HTTP"] = HttpEndpoint;
        environment["MACBETH_API_KEY"] = ApiKey;
        environment["MACBETH_MQTT_USER"] = MqttUser;
        environment["MACBETH_MQTT_PASSWORD"] = MqttPassword;
    }
}
