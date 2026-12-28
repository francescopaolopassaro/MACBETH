using System.Net;
using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class LogStreamTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-logs", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private sealed class LogRunner(string output) : ICommandRunner
    {
        public IReadOnlyList<string> LastArguments { get; private set; } = [];

        public Task<CommandResult> RunAsync(string file, IReadOnlyList<string> arguments, string? standardInput, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CommandResult(0, string.Empty, string.Empty));

        public async IAsyncEnumerable<string> StreamLinesAsync(string file, IReadOnlyList<string> arguments, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            LastArguments = arguments;
            foreach (var line in output.Split('\n', StringSplitOptions.RemoveEmptyEntries))
            {
                yield return line;
            }

            await Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Multi_pod_logs_are_streamed_as_server_sent_events_with_pod_prefixes()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var reader = keys.Create(ApiRole.Reader);
        var runner = new LogRunner("[shop-1/app] order created\n[shop-2/app] order paid");

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(runner);
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Api-Key", reader);
        var response = await http.GetAsync("/api/v1/platform/logs?namespace=prod&selector=app%3Dshop&tail=50");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("text/event-stream", response.Content.Headers.ContentType!.MediaType);
        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("data: [shop-1/app] order created\n\n", body);
        Assert.Contains("data: [shop-2/app] order paid\n\n", body);

        Assert.Contains("logs", runner.LastArguments);
        Assert.Contains("--prefix=true", runner.LastArguments);
        Assert.Contains("app=shop", runner.LastArguments);
    }

    [Fact]
    public void Selector_and_tail_are_validated_before_any_command_runs()
    {
        var runner = new LogRunner("x");
        var platform = new KubernetesPlatform(runner);
        Assert.Throws<ArgumentException>(() => platform.StreamPodLogsAsync("prod", "app=shop; rm -rf /", 10));
        Assert.Throws<ArgumentException>(() => platform.StreamPodLogsAsync("prod", "", 10));
        Assert.Throws<ArgumentException>(() => platform.StreamPodLogsAsync("prod", "app=shop", 20000));
        Assert.Throws<ArgumentException>(() => platform.StreamPodLogsAsync("Bad Namespace", "app=shop", 10));
        Assert.Empty(runner.LastArguments);
    }
}
