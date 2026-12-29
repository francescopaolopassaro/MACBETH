using Aspire.Hosting.ApplicationModel;

namespace Macbeth.Aspire.Hosting;

/// <summary>
/// MACBETH as seen by an AppHost, however it runs: inside the AppHost, in a container, as a local Rust process
/// or on a server that already exists. The connection string is the MQTT address (<c>mqtt://host:port</c>).
/// </summary>
public interface IMacbethResource : IResourceWithConnectionString
{
    /// <summary>Adds the variables a client needs besides the connection string (API address, keys, credentials).</summary>
    void ConfigureClient(IDictionary<string, object> environment);
}
