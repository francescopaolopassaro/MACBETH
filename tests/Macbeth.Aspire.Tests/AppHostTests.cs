using System.Text;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Macbeth.Aspire.Hosting;
using Macbeth.Sdk;
using Macbeth.Protocol.Mqtt;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Aspire.Tests;

/// <summary>Runs the real AppHost: the embedded broker plus the sample client. No Docker and no server needed.</summary>
public sealed class AppHostTests
{
    [Fact]
    public async Task AppHost_starts_macbeth_without_a_server_and_the_sample_client_finishes()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var builder = await DistributedApplicationTestingBuilder.CreateAsync(typeof(MacbethAppHostMarker), timeout.Token);
        await using var app = await builder.BuildAsync(timeout.Token);
        await app.StartAsync(timeout.Token);

        var notifications = app.Services.GetRequiredService<ResourceNotificationService>();
        await notifications.WaitForResourceAsync("macbeth", KnownResourceStates.Running, timeout.Token);

        var connection = new Uri((await app.GetConnectionStringAsync("macbeth", timeout.Token))!);
        await using var client = new MqttClient();
        await client.ConnectAsync(connection.Host, connection.Port, "aspire-test", cancellationToken: timeout.Token);
        await client.PublishAsync("aspire/test", Encoding.UTF8.GetBytes("hi"), qos: 1);

        var finished = await notifications.WaitForResourceAsync("sample-client", e => e.Snapshot.State?.Text == KnownResourceStates.Finished, timeout.Token);
        Assert.Equal(0, finished.Snapshot.ExitCode);
    }

    [Fact]
    public async Task AppHost_runs_the_rust_server_and_its_clients_can_use_it()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var builder = await DistributedApplicationTestingBuilder.CreateAsync(typeof(MacbethAppHostMarker), ["--Macbeth:Mode=Rust"], timeout.Token);
        var resource = Assert.Single(builder.Resources.OfType<MacbethRustResource>());
        await using var app = await builder.BuildAsync(timeout.Token);
        await app.StartAsync(timeout.Token);

        var notifications = app.Services.GetRequiredService<ResourceNotificationService>();
        await notifications.WaitForResourceHealthyAsync("macbeth", timeout.Token);

        var options = new RustConnectionOptions(resource.Token);
        await using var line = await MacbethRustClient.ConnectAsync("127.0.0.1", resource.Port, options, timeout.Token);
        await line.PingAsync(timeout.Token);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            MacbethRustClient.ConnectAsync("127.0.0.1", resource.Port, options with { Token = "wrong-token-0123456789" }, timeout.Token));

        var connection = new Uri((await app.GetConnectionStringAsync("macbeth", timeout.Token))!);
        await using var mqtt = new MqttClient();
        await mqtt.ConnectAsync(connection.Host, connection.Port, "aspire-rust", cancellationToken: timeout.Token);
        await mqtt.PublishAsync("aspire/rust", Encoding.UTF8.GetBytes("hi"), qos: 1);
    }

    [Fact]
    public async Task AppHost_uses_a_server_that_already_runs()
    {
        // The "physical server": a broker with HTTP API and MQTT users, outside the AppHost.
        var data = Path.Combine(Path.GetTempPath(), "macbeth-aspire-external", Guid.NewGuid().ToString("N"));
        const string password = "external-password";
        const string apiKey = "mbk_external_0123456789abcdef";
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await using var server = await ExternalServer.StartAsync(data, "device", password, apiKey);

        var builder = await DistributedApplicationTestingBuilder.CreateAsync(typeof(MacbethAppHostMarker),
        [
            "--Macbeth:Mode=Server", $"--Macbeth:MqttUrl=mqtt://127.0.0.1:{server.MqttPort}", $"--Macbeth:HttpUrl={server.HttpUrl}",
            $"--Macbeth:ApiKey={apiKey}", "--Macbeth:MqttUser=device", $"--Macbeth:MqttPassword={password}",
        ], timeout.Token);
        await using var app = await builder.BuildAsync(timeout.Token);
        await app.StartAsync(timeout.Token);

        var notifications = app.Services.GetRequiredService<ResourceNotificationService>();
        var finished = await notifications.WaitForResourceAsync("sample-client", e => e.Snapshot.State?.Text == KnownResourceStates.Finished, timeout.Token);
        Assert.Equal(0, finished.Snapshot.ExitCode);
        Assert.True(server.Broker.Log.NextOffset >= 20, "the sample client published to the external server");
    }

    /// <summary>Needs Docker and builds the server image, so it runs only with MACBETH_TEST_DOCKER=1.</summary>
    [Fact]
    public async Task AppHost_runs_the_server_in_docker()
    {
        if (Environment.GetEnvironmentVariable("MACBETH_TEST_DOCKER") != "1")
        {
            return;
        }

        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        var builder = await DistributedApplicationTestingBuilder.CreateAsync(typeof(MacbethAppHostMarker), ["--Macbeth:Mode=Docker"], timeout.Token);
        await using var app = await builder.BuildAsync(timeout.Token);
        await app.StartAsync(timeout.Token);

        var notifications = app.Services.GetRequiredService<ResourceNotificationService>();
        var finished = await notifications.WaitForResourceAsync("sample-client", e => e.Snapshot.State?.Text == KnownResourceStates.Finished, timeout.Token);
        Assert.Equal(0, finished.Snapshot.ExitCode);
    }
}
