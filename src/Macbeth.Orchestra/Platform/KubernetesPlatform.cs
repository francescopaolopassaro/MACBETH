using System.Text.Json;
using System.Text.RegularExpressions;

namespace Macbeth.Orchestra.Platform;

public sealed record NodeInfo(string Name, bool Ready, IReadOnlyList<string> Roles, string KubeletVersion);

public sealed record PodInfo(string Namespace, string Name, string Phase, string? NodeName, IReadOnlyList<string> Images);

/// <summary>
/// Cluster management through <c>kubectl</c> (Kubernetes) or <c>oc</c> (OpenShift). The CLI is chosen from an allow-list,
/// and the kubeconfig and credentials stay with that CLI, never inside MACBETH.
/// </summary>
public sealed partial class KubernetesPlatform(ICommandRunner runner, string cli = "kubectl")
{
    public static readonly string[] AllowedClis = ["kubectl", "oc"];

    [GeneratedRegex("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")]
    private static partial Regex DnsLabel();

    public static void ValidateName(string name, string what)
    {
        if (!DnsLabel().IsMatch(name))
        {
            throw new ArgumentException($"{what} must be a DNS label (lowercase letters, digits and '-', max 63 characters).", what);
        }
    }

    public static string ValidateCli(string cli) =>
        AllowedClis.Contains(cli) ? cli : throw new ArgumentException("cli must be 'kubectl' or 'oc'.", nameof(cli));

    public async Task<IReadOnlyList<NodeInfo>> ListNodesAsync(CancellationToken cancellationToken = default)
    {
        var json = await RunAsync(["get", "nodes", "-o", "json"], null, cancellationToken);
        var nodes = new List<NodeInfo>();
        foreach (var item in JsonDocument.Parse(json).RootElement.GetProperty("items").EnumerateArray())
        {
            var name = item.GetProperty("metadata").GetProperty("name").GetString() ?? string.Empty;
            var ready = item.GetProperty("status").TryGetProperty("conditions", out var conditions)
                && conditions.EnumerateArray().Any(c => c.GetProperty("type").GetString() == "Ready" && c.GetProperty("status").GetString() == "True");
            var roles = new List<string>();
            if (item.GetProperty("metadata").TryGetProperty("labels", out var labels))
            {
                roles.AddRange(labels.EnumerateObject()
                    .Where(p => p.Name.StartsWith("node-role.kubernetes.io/", StringComparison.Ordinal))
                    .Select(p => p.Name["node-role.kubernetes.io/".Length..]));
            }

            var version = item.GetProperty("status").TryGetProperty("nodeInfo", out var info)
                && info.TryGetProperty("kubeletVersion", out var v) ? v.GetString() ?? string.Empty : string.Empty;
            nodes.Add(new NodeInfo(name, ready, roles, version));
        }

        return nodes;
    }

    public async Task<IReadOnlyList<PodInfo>> ListPodsAsync(string @namespace, CancellationToken cancellationToken = default)
    {
        ValidateName(@namespace, "namespace");
        var json = await RunAsync(["get", "pods", "-n", @namespace, "-o", "json"], null, cancellationToken);
        var pods = new List<PodInfo>();
        foreach (var item in JsonDocument.Parse(json).RootElement.GetProperty("items").EnumerateArray())
        {
            var metadata = item.GetProperty("metadata");
            var status = item.GetProperty("status");
            var nodeName = item.GetProperty("spec").TryGetProperty("nodeName", out var n) ? n.GetString() : null;
            var images = item.GetProperty("spec").GetProperty("containers").EnumerateArray()
                .Select(c => c.GetProperty("image").GetString() ?? string.Empty).ToList();
            pods.Add(new PodInfo(
                metadata.GetProperty("namespace").GetString() ?? @namespace,
                metadata.GetProperty("name").GetString() ?? string.Empty,
                status.TryGetProperty("phase", out var phase) ? phase.GetString() ?? "Unknown" : "Unknown",
                nodeName,
                images));
        }

        return pods;
    }

    /// <summary>Applies a manifest (YAML or JSON) with <c>apply -f -</c>. Returns the CLI output.</summary>
    public Task<string> ApplyManifestAsync(string manifest, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(manifest);
        return RunAsync(["apply", "-f", "-"], manifest, cancellationToken);
    }

    public Task<string> DeletePodAsync(string @namespace, string name, CancellationToken cancellationToken = default)
    {
        ValidateName(@namespace, "namespace");
        ValidateName(name, "name");
        return RunAsync(["delete", "pod", name, "-n", @namespace, "--ignore-not-found"], null, cancellationToken);
    }

    /// <summary>
    /// Follows the logs of every pod and container that matches a label selector (like stern or Lens multi-pod logs).
    /// Each line is prefixed with its pod and container. The stream runs until the caller stops reading.
    /// </summary>
    public IAsyncEnumerable<string> StreamPodLogsAsync(string @namespace, string selector, int tail, CancellationToken cancellationToken = default)
    {
        ValidateName(@namespace, "namespace");
        if (string.IsNullOrWhiteSpace(selector) || !LabelSelector().IsMatch(selector))
        {
            throw new ArgumentException("selector must be a label selector such as app=shop,tier!=db.", nameof(selector));
        }

        if (tail is < 0 or > 10000)
        {
            throw new ArgumentException("tail must be between 0 and 10000.", nameof(tail));
        }

        return runner.StreamLinesAsync(ValidateCli(cli), [
            "logs", "-n", @namespace, "-l", selector,
            "--all-containers=true", "--prefix=true", "--follow=true", "--ignore-errors=true",
            "--max-log-requests=20", $"--tail={tail}",
        ], cancellationToken);
    }

    [GeneratedRegex("^[A-Za-z0-9_./=,!\\-]{1,256}$")]
    private static partial Regex LabelSelector();

    private async Task<string> RunAsync(IReadOnlyList<string> arguments, string? stdin, CancellationToken cancellationToken)
    {
        var result = await runner.RunAsync(ValidateCli(cli), arguments, stdin, cancellationToken);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException($"{cli} failed (exit {result.ExitCode}): {result.Stderr.Trim()}");
        }

        return result.Stdout;
    }
}
