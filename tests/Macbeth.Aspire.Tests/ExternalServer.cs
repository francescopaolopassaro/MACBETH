using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Macbeth.Protocol.Mqtt;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Aspire.Tests;

/// <summary>A MACBETH server started by the test, standing for one that runs on another machine.</summary>
internal sealed class ExternalServer : IAsyncDisposable
{
    private readonly string _data;
    private readonly WebApplication _http;
    private readonly MqttServer _mqtt;

    private ExternalServer(string data, MacbethBroker broker, MqttServer mqtt, WebApplication http) =>
        (_data, Broker, _mqtt, _http) = (data, broker, mqtt, http);

    public MacbethBroker Broker { get; }

    public int MqttPort => _mqtt.LocalPort;

    public string HttpUrl => _http.Urls.First();

    public static async Task<ExternalServer> StartAsync(string data, string user, string password, string apiKey)
    {
        var broker = new MacbethBroker(data);
        var acl = new TopicAcl();
        var mqtt = new MqttServer(broker, new MqttServerOptions { Port = 0, IpAddress = "127.0.0.1", Username = user, Password = password, Acl = acl });
        await mqtt.StartAsync();

        var keys = new ApiKeyStore();
        keys.Register(apiKey, ApiRole.Admin);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(acl);
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(new ProcessCommandRunner());
        var http = builder.Build();
        http.MapMacbethOrchestra();
        await http.StartAsync();
        return new ExternalServer(data, broker, mqtt, http);
    }

    public async ValueTask DisposeAsync()
    {
        await _http.DisposeAsync();
        await _mqtt.DisposeAsync();
        Broker.Dispose();
        if (Directory.Exists(_data)) Directory.Delete(_data, recursive: true);
    }
}
