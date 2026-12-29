using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>The Rust <c>macbeth-server</c>, run by the AppHost as a local process (no Docker).</summary>
public sealed class MacbethRustResource(string name, string command, string workingDirectory, int port, int mqttPort, string token)
    : ExecutableResource(name, command, workingDirectory), IMacbethResource
{
    /// <summary>Port of the line protocol (streams, queues, partitions).</summary>
    public int Port { get; } = port;

    public int MqttPort { get; } = mqttPort;

    /// <summary>Token of the line protocol, generated at each start.</summary>
    public string Token { get; } = token;

    public void ConfigureClient(IDictionary<string, object> environment)
    {
        environment["MACBETH_TCP"] = string.Create(System.Globalization.CultureInfo.InvariantCulture, $"127.0.0.1:{Port}");
        environment["MACBETH_TOKEN"] = Token;
    }

    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"mqtt://127.0.0.1:{MqttPort.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
}
