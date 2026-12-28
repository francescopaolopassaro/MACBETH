using Macbeth.Aspire.Hosting;

// One-command local environment: a MACBETH server plus the sample client, started by Aspire.
// Run with: dotnet run --project src/Macbeth.Aspire.AppHost
var builder = DistributedApplication.CreateBuilder(args);

var repositoryRoot = Path.GetFullPath(Path.Combine(builder.AppHostDirectory, "..", ".."));

var macbeth = builder.AddMacbethServer("macbeth", mqttPort: 1883, httpPort: 8080);

builder.AddExecutable(
        "sample-client",
        "dotnet",
        repositoryRoot,
        "run", "--project", Path.Combine("src", "Macbeth.Samples.Client", "Macbeth.Samples.Client.csproj"))
    .WaitFor(macbeth)
    .WithEnvironment("ConnectionStrings__macbeth", "mqtt://localhost:1883");

builder.Build().Run();
