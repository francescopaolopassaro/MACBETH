using System.Net.Sockets;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Macbeth.Aspire.Client;

/// <summary>Reports healthy when the MACBETH endpoint accepts a TCP connection within the configured timeout.</summary>
public sealed class MacbethHealthCheck(IOptions<MacbethClientOptions> options) : IHealthCheck
{
    private const int DefaultMqttPort = 1883;

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var endpoint = options.Value.Endpoint;
        var port = endpoint.Port > 0 ? endpoint.Port : DefaultMqttPort;

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(options.Value.HealthCheckTimeout);

        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(endpoint.Host, port, cts.Token);
            return HealthCheckResult.Healthy($"MACBETH reachable at {endpoint.Host}:{port}.");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return HealthCheckResult.Unhealthy($"MACBETH probe timed out at {endpoint.Host}:{port}.");
        }
        catch (SocketException ex)
        {
            return HealthCheckResult.Unhealthy($"MACBETH unreachable at {endpoint.Host}:{port}: {ex.Message}", ex);
        }
    }
}
