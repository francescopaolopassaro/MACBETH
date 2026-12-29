using System.Globalization;
using System.Net.Sockets;
using System.Security.Cryptography;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Macbeth.Aspire.Hosting;

public static class MacbethRustBuilderExtensions
{
    /// <summary>
    /// Adds the Rust server as a local process. The program is, in order: <paramref name="executablePath"/>,
    /// the <c>MACBETH_SERVER_PATH</c> environment variable, a build found in a <c>rust/target</c> folder above the AppHost,
    /// <c>cargo run</c> when the Rust sources are there, or <c>macbeth-server</c> on the PATH.
    /// </summary>
    public static IResourceBuilder<MacbethRustResource> AddMacbethRust(
        this IDistributedApplicationBuilder builder,
        string name = "macbeth-rust",
        int? port = null,
        int? mqttPort = null,
        string? dataDirectory = null,
        string? executablePath = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var (command, prefix, workingDirectory) = Locate(builder.AppHostDirectory, executablePath);
        var resource = new MacbethRustResource(name, command, workingDirectory,
            port ?? MacbethBuilderExtensions.FreePort(), mqttPort ?? MacbethBuilderExtensions.FreePort(),
            Convert.ToHexString(RandomNumberGenerator.GetBytes(24)));
        var data = Path.GetFullPath(dataDirectory ?? Path.Combine(".macbeth", name, "data"), builder.AppHostDirectory);
        Directory.CreateDirectory(Path.GetDirectoryName(data)!);

        // Dependents wait until the port accepts connections, not only until the process exists.
        var check = name + "-tcp";
        builder.Services.AddHealthChecks().AddAsyncCheck(check, async ct =>
        {
            try
            {
                using var client = new TcpClient();
                await client.ConnectAsync("127.0.0.1", resource.Port, ct);
                return HealthCheckResult.Healthy();
            }
            catch (SocketException ex)
            {
                return HealthCheckResult.Unhealthy("Not listening yet.", ex);
            }
        });

        return builder.AddResource(resource)
            .WithArgs([
                .. prefix,
                "--data", data,
                "--bind", "127.0.0.1",
                "--port", resource.Port.ToString(CultureInfo.InvariantCulture),
                "--mqtt-port", resource.MqttPort.ToString(CultureInfo.InvariantCulture),
            ])
            .WithEnvironment("MACBETH_TOKEN", resource.Token)
            .WithHealthCheck(check)
            .ExcludeFromManifest();
    }

    private static (string Command, string[] Prefix, string WorkingDirectory) Locate(string appHostDirectory, string? executablePath)
    {
        var explicitPath = executablePath ?? Environment.GetEnvironmentVariable("MACBETH_SERVER_PATH");
        if (!string.IsNullOrWhiteSpace(explicitPath))
        {
            var full = Path.GetFullPath(explicitPath, appHostDirectory);
            return (full, [], Path.GetDirectoryName(full)!);
        }

        var file = OperatingSystem.IsWindows() ? "macbeth-server.exe" : "macbeth-server";
        for (var folder = new DirectoryInfo(appHostDirectory); folder is not null; folder = folder.Parent)
        {
            var rust = Path.Combine(folder.FullName, "rust");
            if (!File.Exists(Path.Combine(rust, "Cargo.toml")))
            {
                continue;
            }

            var built = new[] { "release", "debug" }.Select(p => Path.Combine(rust, "target", p, file)).Where(File.Exists)
                .OrderByDescending(File.GetLastWriteTimeUtc).FirstOrDefault();
            return built is not null
                ? (built, [], rust)
                : ("cargo", ["run", "--release", "-p", "macbeth-server", "--"], rust);
        }

        return ("macbeth-server", [], appHostDirectory);
    }
}
