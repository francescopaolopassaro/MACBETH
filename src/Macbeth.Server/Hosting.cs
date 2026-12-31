using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace Macbeth.Server;

/// <summary>Starts and stops the MQTT listener with the host.</summary>
internal sealed class MqttHostedService(MqttServer server) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => server.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => server.StopAsync();
}

internal sealed class AmqpHostedService(Macbeth.Protocol.Amqp.AmqpServer server) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        server.Start();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => server.DisposeAsync().AsTask();
}

internal sealed class LineHostedService(Macbeth.Protocol.Line.LineServer server) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        server.Start();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => server.DisposeAsync().AsTask();
}

/// <summary>Background maintenance: reclaims expired leases every second and applies compaction and retention periodically.</summary>
internal sealed class MaintenanceService(MacbethBroker broker, IConfiguration config) : BackgroundService
{
    private TimeSpan RetentionInterval => TimeSpan.FromSeconds(Math.Max(1, config.GetValue("Macbeth:Log:RetentionCheckSeconds", 600)));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var reclaimTimer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        using var retentionTimer = new PeriodicTimer(RetentionInterval);

        var reclaim = Task.Run(async () =>
        {
            while (await reclaimTimer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                broker.ReclaimExpiredLeases();
            }
        }, stoppingToken);

        var retention = Task.Run(async () =>
        {
            while (await retentionTimer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                broker.ApplyRetention();
            }
        }, stoppingToken);

        var compaction = config.GetValue("Macbeth:Log:CompactionIntervalSeconds", 0) is > 0 and var every
            ? Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(every));
                while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
                {
                    try
                    {
                        broker.CompactLog();
                    }
                    catch (IOException e)
                    {
                        Console.Error.WriteLine($"compaction: {e.Message}"); // tried again at the next interval
                    }
                }
            }, stoppingToken)
            : Task.CompletedTask;

        try
        {
            await Task.WhenAll(reclaim, retention, compaction).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // normal shutdown
        }
    }
}
