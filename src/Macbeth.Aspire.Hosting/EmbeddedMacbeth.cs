using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Macbeth.Protocol.Mqtt;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Macbeth.Aspire.Hosting;

/// <summary>The broker, the MQTT listener and the HTTP API of one <see cref="MacbethResource"/>.</summary>
internal sealed class EmbeddedMacbeth(string dataDirectory) : IAsyncDisposable
{
    private MacbethBroker? _broker;
    private MqttServer? _mqtt;
    private WebApplication? _http;

    public async Task StartAsync(MacbethResource resource, CancellationToken ct)
    {
        _broker = new MacbethBroker(dataDirectory);
        var acl = new TopicAcl();
        _mqtt = new MqttServer(_broker, new MqttServerOptions { Port = resource.MqttPort, IpAddress = "127.0.0.1", Acl = acl });
        await _mqtt.StartAsync();

        var keys = new ApiKeyStore();
        keys.Register(resource.ApiKey, ApiRole.Admin);
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.UseUrls(resource.HttpUrl);
        builder.Services.AddSingleton(_broker);
        builder.Services.AddSingleton(acl);
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton(_mqtt);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(new ProcessCommandRunner());
        _http = builder.Build();
        _http.MapMacbethOrchestra();
        await _http.StartAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        if (_http is not null) await _http.DisposeAsync();
        if (_mqtt is not null) await _mqtt.DisposeAsync();
        _broker?.Dispose();
    }
}
