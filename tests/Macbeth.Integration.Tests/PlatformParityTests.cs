using System.Diagnostics;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json.Nodes;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

/// <summary>
/// The platform pages of both servers, with kubectl and docker replaced by scripts that print what is in a file: no
/// cluster and no registry is involved. Windows only, as the other tests that start the Rust server.
/// </summary>
public sealed class PlatformParityTests : IDisposable
{
    private const string Key = "platform-test-key-0123456789";
    private readonly string _root = Directory.CreateTempSubdirectory("macbeth-platform-").FullName;

    private const string Nodes = """
        {"items":[{"metadata":{"name":"n1","labels":{"node-role.kubernetes.io/control-plane":"","zone":"a"}},"status":{"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"kubeletVersion":"v1.31.0"}}},
        {"metadata":{"name":"n2"},"status":{}}]}
        """;

    private const string Pods = """
        {"items":[{"metadata":{"name":"web-1","namespace":"shop"},"status":{"phase":"Running"},"spec":{"nodeName":"n1","containers":[{"image":"web:1"},{"image":"proxy:2"}]}},
        {"metadata":{"name":"web-2","namespace":"shop"},"status":{},"spec":{"containers":[]}}]}
        """;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static string Output(string file, string[] arguments) => file switch
    {
        "docker" => "pushed\r\n",
        _ => arguments[0] switch
        {
            "get" => arguments[1] == "nodes" ? Nodes : Pods,
            "apply" => "applied\r\n",
            _ => "deleted\r\n",
        },
    };

    private sealed class Scripted : ICommandRunner
    {
        public Task<CommandResult> RunAsync(string file, IReadOnlyList<string> arguments, string? standardInput, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CommandResult(0, Output(file, [.. arguments]), string.Empty));

        public async IAsyncEnumerable<string> StreamLinesAsync(string file, IReadOnlyList<string> arguments, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            yield return "first line";
            yield return "second line";
        }
    }

    private string Script(string name, string body)
    {
        var path = Path.Combine(_root, name + ".cmd");
        File.WriteAllText(path, "@echo off\r\n" + body.ReplaceLineEndings("\r\n"));
        return path;
    }

    private static async Task<List<string>> ScenarioAsync(HttpClient http)
    {
        var replies = new List<string>();
        async Task Send(HttpMethod method, string path, HttpContent? content = null)
        {
            using var request = new HttpRequestMessage(method, "/api/v1/platform/" + path) { Content = content };
            using var response = await http.SendAsync(request);
            var text = await response.Content.ReadAsStringAsync();
            var type = response.Content.Headers.ContentType?.MediaType;
            // The wording of errors differs; what is refused must not.
            var said = (int)response.StatusCode >= 400 ? string.Empty : type == "application/json" ? JsonNode.Parse(text)!.ToJsonString() : text;
            replies.Add($"{method} {path} -> {(int)response.StatusCode} {said}");
        }

        await Send(HttpMethod.Get, "nodes");
        await Send(HttpMethod.Get, "pods?namespace=shop&cli=oc");
        await Send(HttpMethod.Get, "pods?namespace=Not%20valid");
        await Send(HttpMethod.Get, "nodes?cli=rm");
        await Send(HttpMethod.Post, "manifests", new StringContent("kind: Pod\nmetadata:\n  name: x\n"));
        await Send(HttpMethod.Post, "manifests", new StringContent("   "));
        await Send(HttpMethod.Delete, "pods/shop/web-1");
        await Send(HttpMethod.Delete, "pods/shop/-x");
        await Send(HttpMethod.Get, "logs?namespace=shop&selector=app%3Dweb&tail=5");
        await Send(HttpMethod.Get, "logs?namespace=shop&selector=");
        await Send(HttpMethod.Get, "logs?namespace=shop&selector=app%3Dweb&tail=20000");
        await Send(HttpMethod.Post, "images/push", JsonContent.Create(new { reference = "registry.local:5000/web:1" }));
        await Send(HttpMethod.Post, "images/push", JsonContent.Create(new { reference = "web:1; rm -rf /" }));
        await Send(HttpMethod.Post, "images/push", JsonContent.Create(new { reference = "web:1", registry = "registry.local", credentialSecret = "missing" }));
        return replies;
    }

    [Fact]
    public async Task The_two_servers_answer_the_same_about_the_platform()
    {
        var binary = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "rust", "target", "debug", "macbeth-server.exe"));
        if (!File.Exists(binary)) return;

        using var broker = new MacbethBroker(Path.Combine(_root, "net"));
        var keys = new ApiKeyStore();
        keys.Register(Key, ApiRole.Admin);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(new Scripted());
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        foreach (var (file, content) in new[] { ("nodes.json", Nodes), ("pods.json", Pods), ("applied.txt", "applied\r\n"), ("deleted.txt", "deleted\r\n"), ("pushed.txt", "pushed\r\n"), ("lines.txt", "first line\r\nsecond line\r\n") })
        {
            File.WriteAllText(Path.Combine(_root, file), content, new UTF8Encoding(false));
        }

        var kubectl = Script("kubectl", """
            if "%1"=="get" if "%2"=="nodes" type "%~dp0nodes.json"
            if "%1"=="get" if "%2"=="pods" type "%~dp0pods.json"
            if "%1"=="apply" type "%~dp0applied.txt"
            if "%1"=="delete" type "%~dp0deleted.txt"
            if "%1"=="logs" type "%~dp0lines.txt"

            """);
        var docker = Script("docker", "type \"%~dp0pushed.txt\"\n");
        const int port = 19520;
        File.WriteAllText(Path.Combine(_root, "admin"), Key);
        var start = new ProcessStartInfo(binary, $"--data \"{Path.Combine(_root, "rust")}\" --port {port} --mqtt-port 0 --http-port {port + 1} --api-key-file \"{Path.Combine(_root, "admin")}\"")
        { UseShellExecute = false, CreateNoWindow = true };
        start.Environment["MACBETH_KUBECTL"] = kubectl;
        start.Environment["MACBETH_OC"] = kubectl;
        start.Environment["MACBETH_DOCKER"] = docker;
        using var process = Process.Start(start)!;
        try
        {
            using var rust = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port + 1}") };
            for (var i = 0; ; i++)
            {
                try
                {
                    (await rust.GetAsync("/api/v1/health")).EnsureSuccessStatusCode();
                    break;
                }
                catch (HttpRequestException) when (i < 20)
                {
                    await Task.Delay(100);
                }
            }

            using var net = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
            net.DefaultRequestHeaders.Add("X-Api-Key", Key);
            rust.DefaultRequestHeaders.Add("X-Api-Key", Key);
            var expected = await ScenarioAsync(net);
            var actual = await ScenarioAsync(rust);
            Assert.Equal(string.Join('\n', expected), string.Join('\n', actual));
            Assert.Contains(expected, r => r.StartsWith("GET nodes -> 200 [{", StringComparison.Ordinal));
            Assert.Contains(expected, r => r.Contains("data: second line", StringComparison.Ordinal));
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            process.WaitForExit();
        }
    }
}
