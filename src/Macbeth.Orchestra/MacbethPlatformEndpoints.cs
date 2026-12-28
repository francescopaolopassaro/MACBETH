using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

/// <summary>
/// Cluster and image management: list nodes and pods, apply or delete pods, push images.
/// Reads are open to Readers; every write is Admin-only through the protected /api/v1 group.
/// </summary>
public static class MacbethPlatformEndpoints
{
    private const int MaxManifestBytes = 1024 * 1024;

    public sealed record PushImageRequest(string Reference, string? Registry, string? CredentialSecret);

    public static RouteGroupBuilder MapMacbethPlatform(this RouteGroupBuilder api)
    {
        api.MapGet("/platform/nodes", async ([FromServices] ICommandRunner runner, string cli = "kubectl", CancellationToken ct = default) =>
            await Guarded(async () => Results.Ok(await new KubernetesPlatform(runner, cli).ListNodesAsync(ct))));

        api.MapGet("/platform/pods", async ([FromServices] ICommandRunner runner, string @namespace = "default", string cli = "kubectl", CancellationToken ct = default) =>
            await Guarded(async () => Results.Ok(await new KubernetesPlatform(runner, cli).ListPodsAsync(@namespace, ct))));

        api.MapPost("/platform/manifests", async (HttpRequest request, [FromServices] ICommandRunner runner, string cli = "kubectl", CancellationToken ct = default) =>
        {
            if (request.ContentLength is > MaxManifestBytes)
            {
                return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
            }

            using var reader = new StreamReader(request.Body);
            var manifest = await reader.ReadToEndAsync(ct);
            return await Guarded(async () => Results.Ok(new { output = await new KubernetesPlatform(runner, cli).ApplyManifestAsync(manifest, ct) }));
        });

        // Live logs of every matching pod and container, as server-sent events. Readers may watch.
        api.MapGet("/platform/logs", async (HttpContext http, [FromServices] ICommandRunner runner, string @namespace = "default", string selector = "", int tail = 100, string cli = "kubectl") =>
        {
            IAsyncEnumerable<string> lines;
            try
            {
                lines = new KubernetesPlatform(runner, cli).StreamPodLogsAsync(@namespace, selector, tail, http.RequestAborted);
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }

            http.Response.ContentType = "text/event-stream";
            http.Response.Headers.CacheControl = "no-cache";
            await http.Response.StartAsync();
            try
            {
                await foreach (var line in lines.WithCancellation(http.RequestAborted))
                {
                    await http.Response.WriteAsync("data: " + line.Replace("\r", string.Empty).Replace("\n", " ") + "\n\n", http.RequestAborted);
                    await http.Response.Body.FlushAsync(http.RequestAborted);
                }
            }
            catch (OperationCanceledException)
            {
                // The viewer closed the page.
            }
            catch (InvalidOperationException ex)
            {
                await http.Response.WriteAsync("event: error\ndata: " + ex.Message.Replace("\n", " ") + "\n\n");
            }

            return Results.Empty;
        });

        api.MapDelete("/platform/pods/{namespace}/{name}", async ([FromServices] ICommandRunner runner, string @namespace, string name, string cli = "kubectl", CancellationToken ct = default) =>
            await Guarded(async () => Results.Ok(new { output = await new KubernetesPlatform(runner, cli).DeletePodAsync(@namespace, name, ct) })));

        api.MapPost("/platform/images/push", async (PushImageRequest request, [FromServices] ICommandRunner runner, [FromServices] ISecretStore secrets, CancellationToken ct) =>
            await Guarded(async () =>
            {
                var registry = new DockerRegistry(runner, (name, token) => secrets.GetAsync(name, token));
                return Results.Ok(new { output = await registry.PushAsync(request.Reference, request.Registry, request.CredentialSecret, ct) });
            }));

        return api;
    }

    private static async Task<IResult> Guarded(Func<Task<IResult>> action)
    {
        try
        {
            return await action();
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(new { error = ex.Message });
        }
        catch (InvalidOperationException ex)
        {
            return Results.Problem(detail: ex.Message, statusCode: StatusCodes.Status502BadGateway);
        }
    }
}
