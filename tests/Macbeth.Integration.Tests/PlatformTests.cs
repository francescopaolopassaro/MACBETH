using Macbeth.Orchestra.Platform;

namespace Macbeth.Integration.Tests;

public sealed class PlatformTests
{
    private sealed class FakeRunner(Func<string, IReadOnlyList<string>, CommandResult> respond) : ICommandRunner
    {
        public List<(string File, string[] Args, string? Stdin)> Calls { get; } = [];

        public Task<CommandResult> RunAsync(string file, IReadOnlyList<string> arguments, string? standardInput, CancellationToken cancellationToken = default)
        {
            Calls.Add((file, arguments.ToArray(), standardInput));
            return Task.FromResult(respond(file, arguments));
        }

        public async IAsyncEnumerable<string> StreamLinesAsync(string file, IReadOnlyList<string> arguments, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            Calls.Add((file, arguments.ToArray(), null));
            foreach (var line in respond(file, arguments).Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries))
            {
                await Task.Yield();
                yield return line;
            }
        }
    }

    private const string NodesJson = """
    {"items":[{"metadata":{"name":"node-1","labels":{"node-role.kubernetes.io/control-plane":"","kubernetes.io/os":"linux"}},
      "status":{"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"kubeletVersion":"v1.33.0"}}},
     {"metadata":{"name":"node-2","labels":{"node-role.kubernetes.io/worker":""}},
      "status":{"conditions":[{"type":"Ready","status":"False"}],"nodeInfo":{"kubeletVersion":"v1.33.0"}}}]}
    """;

    private const string PodsJson = """
    {"items":[{"metadata":{"name":"macbeth-0","namespace":"prod"},"spec":{"nodeName":"node-1","containers":[{"image":"ghcr.io/acme/macbeth:1.2"}]},"status":{"phase":"Running"}}]}
    """;

    [Fact]
    public async Task Lists_nodes_with_readiness_roles_and_version()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, NodesJson, string.Empty));
        var nodes = await new KubernetesPlatform(runner).ListNodesAsync();

        Assert.Equal(2, nodes.Count);
        Assert.True(nodes[0].Ready);
        Assert.Equal(["control-plane"], nodes[0].Roles);
        Assert.False(nodes[1].Ready);
        Assert.Equal("v1.33.0", nodes[1].KubeletVersion);
        Assert.Equal(["get", "nodes", "-o", "json"], runner.Calls[0].Args);
    }

    [Fact]
    public async Task Lists_pods_with_phase_node_and_images()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, PodsJson, string.Empty));
        var pods = await new KubernetesPlatform(runner).ListPodsAsync("prod");

        var pod = Assert.Single(pods);
        Assert.Equal("macbeth-0", pod.Name);
        Assert.Equal("Running", pod.Phase);
        Assert.Equal("node-1", pod.NodeName);
        Assert.Equal(["ghcr.io/acme/macbeth:1.2"], pod.Images);
    }

    [Fact]
    public async Task Manifest_goes_through_stdin_not_the_command_line()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, "pod/x created", string.Empty));
        await new KubernetesPlatform(runner, "oc").ApplyManifestAsync("apiVersion: v1\nkind: Pod\n");

        var call = Assert.Single(runner.Calls);
        Assert.Equal("oc", call.File);
        Assert.Equal(["apply", "-f", "-"], call.Args);
        Assert.Equal("apiVersion: v1\nkind: Pod\n", call.Stdin);
    }

    [Fact]
    public async Task Invalid_names_and_unknown_clis_never_reach_the_runner()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, "{}", string.Empty));
        var platform = new KubernetesPlatform(runner);

        await Assert.ThrowsAsync<ArgumentException>(() => platform.ListPodsAsync("prod; rm -rf /"));
        await Assert.ThrowsAsync<ArgumentException>(() => platform.DeletePodAsync("prod", "Bad_Name"));
        Assert.Throws<ArgumentException>(() => KubernetesPlatform.ValidateCli("bash"));
        Assert.Empty(runner.Calls);
    }

    [Fact]
    public async Task Non_zero_exit_becomes_an_error_with_the_cli_message()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(1, string.Empty, "Forbidden: pods is forbidden"));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => new KubernetesPlatform(runner).ListPodsAsync("prod"));
        Assert.Contains("Forbidden", error.Message);
    }

    [Fact]
    public async Task Registry_push_sends_the_password_on_stdin_only()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, "pushed", string.Empty));
        var registry = new DockerRegistry(runner, (name, _) => Task.FromResult<string?>(name == "registry.acme" ? "deployer:s3cret" : null));

        await registry.PushAsync("ghcr.io/acme/macbeth:1.2", "ghcr.io", "registry.acme");

        Assert.Equal(2, runner.Calls.Count);
        var login = runner.Calls[0];
        Assert.Equal(["login", "ghcr.io", "-u", "deployer", "--password-stdin"], login.Args);
        Assert.Equal("s3cret", login.Stdin);
        Assert.DoesNotContain("s3cret", login.Args);
        Assert.Equal(["push", "ghcr.io/acme/macbeth:1.2"], runner.Calls[1].Args);
    }

    [Fact]
    public async Task Image_references_with_shell_characters_are_rejected()
    {
        var runner = new FakeRunner((_, _) => new CommandResult(0, string.Empty, string.Empty));
        await Assert.ThrowsAsync<ArgumentException>(() => new DockerRegistry(runner, (_, _) => Task.FromResult<string?>(null)).PushAsync("img;reboot", null, null));
        Assert.Empty(runner.Calls);
    }
}
