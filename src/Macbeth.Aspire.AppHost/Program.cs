using Macbeth.Aspire.Hosting;

// One-command local environment: a MACBETH server plus the sample client, wired through Aspire.
// Run with: dotnet run --project src/Macbeth.Aspire.AppHost
var builder = DistributedApplication.CreateBuilder(args);

var macbeth = builder.AddMacbethServer("macbeth", mqttPort: 1883, httpPort: 8080);

builder.AddProject<Projects.Macbeth_Samples_Client>("sample-client")
    .WithReference(macbeth)
    .WaitFor(macbeth);

builder.Build().Run();
