using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>
/// A MACBETH broker that runs inside the AppHost process: no server to install, no container image, no Docker.
/// It listens on loopback only and stops with the AppHost, so it is for development and tests.
/// </summary>
public sealed class MacbethResource(string name, int mqttPort, int httpPort, string apiKey)
    : Resource(name), IMacbethResource, IResourceWithWaitSupport
{
    public int MqttPort { get; } = mqttPort;

    public int HttpPort { get; } = httpPort;

    /// <summary>Admin key of the HTTP API, generated at each start.</summary>
    public string ApiKey { get; } = apiKey;

    public string HttpUrl => $"http://127.0.0.1:{HttpPort}";

    public void ConfigureClient(IDictionary<string, object> environment)
    {
        environment["MACBETH_HTTP"] = HttpUrl;
        environment["MACBETH_API_KEY"] = ApiKey;
    }

    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"mqtt://127.0.0.1:{MqttPort.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
}
