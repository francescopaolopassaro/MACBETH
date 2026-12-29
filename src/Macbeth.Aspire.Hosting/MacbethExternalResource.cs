using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>Where an existing MACBETH server is, and how to log in. Set only what that server offers.</summary>
public sealed record MacbethServerAddress
{
    /// <summary>MQTT address, for example <c>mqtt://broker.local:1883</c>.</summary>
    public required Uri Mqtt { get; init; }

    /// <summary>HTTP API of the .NET server, for example <c>http://broker.local:8080</c>.</summary>
    public Uri? Http { get; init; }

    public string? ApiKey { get; init; }

    /// <summary>Line protocol of the Rust server, as <c>host:port</c>.</summary>
    public string? Tcp { get; init; }

    public string? Token { get; init; }

    public string? MqttUser { get; init; }

    public string? MqttPassword { get; init; }
}

/// <summary>A MACBETH server that already runs on a machine: the AppHost starts nothing, it only hands out the address.</summary>
public sealed class MacbethExternalResource(string name, MacbethServerAddress address) : Resource(name), IMacbethResource, IResourceWithWaitSupport
{
    public MacbethServerAddress Address { get; } = address;

    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{Address.Mqtt.GetLeftPart(UriPartial.Authority)}");

    public void ConfigureClient(IDictionary<string, object> environment)
    {
        Set("MACBETH_HTTP", Address.Http?.GetLeftPart(UriPartial.Authority));
        Set("MACBETH_API_KEY", Address.ApiKey);
        Set("MACBETH_TCP", Address.Tcp);
        Set("MACBETH_TOKEN", Address.Token);
        Set("MACBETH_MQTT_USER", Address.MqttUser);
        Set("MACBETH_MQTT_PASSWORD", Address.MqttPassword);

        void Set(string key, string? value)
        {
            if (!string.IsNullOrEmpty(value)) environment[key] = value;
        }
    }
}
