using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.Configuration;

namespace Macbeth.Aspire.Hosting;

/// <summary>How an AppHost gets MACBETH.</summary>
public enum MacbethMode
{
    /// <summary>The broker runs inside the AppHost process (default): nothing to install.</summary>
    Library,

    /// <summary>The .NET server in a Docker container.</summary>
    Docker,

    /// <summary>A server that already runs on a machine.</summary>
    Server,

    /// <summary>The Rust server as a local process.</summary>
    Rust,
}

public static class MacbethModeExtensions
{
    /// <summary>
    /// Adds MACBETH the way the configuration says, so that the same AppHost works on a laptop and against a real server.
    /// Read from the section <c>Macbeth</c>: <c>Mode</c> (Library, Docker, Server, Rust) and, for Server,
    /// <c>MqttUrl</c>, <c>HttpUrl</c>, <c>ApiKey</c>, <c>Tcp</c>, <c>Token</c>, <c>MqttUser</c>, <c>MqttPassword</c>.
    /// Keep keys and passwords in user secrets or environment variables, not in appsettings.json.
    /// </summary>
    public static IResourceBuilder<IMacbethResource> AddMacbethFromConfiguration(this IDistributedApplicationBuilder builder, string name = "macbeth")
    {
        ArgumentNullException.ThrowIfNull(builder);
        var section = builder.Configuration.GetSection("Macbeth");
        var text = section["Mode"];
        var mode = MacbethMode.Library;
        if (!string.IsNullOrWhiteSpace(text) && (!Enum.TryParse(text, ignoreCase: true, out mode) || !Enum.IsDefined(mode)))
        {
            throw new InvalidOperationException($"Macbeth:Mode '{text}' is not one of {string.Join(", ", Enum.GetNames<MacbethMode>())}.");
        }

        return mode switch
        {
            MacbethMode.Docker => builder.AddMacbethServer(name),
            MacbethMode.Rust => builder.AddMacbethRust(name),
            MacbethMode.Server => builder.AddExistingMacbeth(name, new MacbethServerAddress
            {
                Mqtt = new Uri(section["MqttUrl"] ?? throw new InvalidOperationException("Macbeth:Mode=Server needs Macbeth:MqttUrl.")),
                Http = section["HttpUrl"] is { Length: > 0 } http ? new Uri(http) : null,
                ApiKey = section["ApiKey"],
                Tcp = section["Tcp"],
                Token = section["Token"],
                MqttUser = section["MqttUser"],
                MqttPassword = section["MqttPassword"],
            }),
            _ => builder.AddMacbeth(name),
        };
    }

    /// <summary>Uses a MACBETH server that already runs on a machine.</summary>
    public static IResourceBuilder<MacbethExternalResource> AddExistingMacbeth(
        this IDistributedApplicationBuilder builder, string name, MacbethServerAddress address)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(address);
        return builder.AddResource(new MacbethExternalResource(name, address))
            .WithInitialState(new CustomResourceSnapshot { ResourceType = "Macbeth server", State = KnownResourceStates.Starting, Properties = [] })
            .ExcludeFromManifest()
            .OnInitializeResource(async (server, e, ct) =>
            {
                await e.Eventing.PublishAsync(new BeforeResourceStartedEvent(server, e.Services), ct);
                await e.Eventing.PublishAsync(new ConnectionStringAvailableEvent(server, e.Services), ct);
                await e.Notifications.PublishUpdateAsync(server, s => s with { State = KnownResourceStates.Running });
            });
    }

    /// <summary>
    /// Connects a resource to MACBETH, however it runs, and makes it wait for it: connection string
    /// <c>ConnectionStrings__name</c> (MQTT) plus the <c>MACBETH_*</c> variables that apply.
    /// </summary>
    public static IResourceBuilder<T> WithMacbeth<T>(this IResourceBuilder<T> builder, IResourceBuilder<IMacbethResource> macbeth)
        where T : IResourceWithEnvironment, IResourceWithWaitSupport
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(macbeth);
        return builder.WithReference(macbeth)
            .WaitFor(macbeth)
            .WithEnvironment(context => macbeth.Resource.ConfigureClient(context.EnvironmentVariables));
    }
}
