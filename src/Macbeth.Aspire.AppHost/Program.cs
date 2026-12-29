using Macbeth.Aspire.Hosting;

// One-command local environment. By default MACBETH runs inside this process: no server or Docker needed.
//   dotnet run --project src/Macbeth.Aspire.AppHost
//   ... -- --Macbeth:Mode=Docker
//   ... -- --Macbeth:Mode=Rust
//   ... -- --Macbeth:Mode=Server --Macbeth:MqttUrl=mqtt://host:1883 --Macbeth:HttpUrl=http://host:8080
//        (the API key in the environment variable Macbeth__ApiKey)
var builder = DistributedApplication.CreateBuilder(args);

var macbeth = builder.AddMacbethFromConfiguration("macbeth");

// The sample client uses the HTTP API, which the Rust server does not have.
if (macbeth.Resource is not MacbethRustResource)
{
    builder.AddProject<Projects.Macbeth_Samples_Client>("sample-client")
        .WithMacbeth(macbeth);
}

builder.Build().Run();

/// <summary>Lets tests start this AppHost with Aspire.Hosting.Testing.</summary>
public sealed class MacbethAppHostMarker;
