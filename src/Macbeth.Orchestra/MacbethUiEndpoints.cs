using System.Reflection;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

/// <summary>
/// Serves the Orchestra web pages (cluster view, dashboard assets) from resources embedded in this assembly.
/// Only files embedded at build time can be served, so there is no path traversal.
/// </summary>
public static class MacbethUiEndpoints
{
    public static IEndpointRouteBuilder MapMacbethUi(this IEndpointRouteBuilder app)
    {
        app.MapGet("/admin.html", () => Serve("admin.html"));
        app.MapGet("/cluster.html", () => Serve("cluster.html"));
        app.MapGet("/dashboard/{file}", (string file) => Serve("dashboard/" + file));
        return app;
    }

    private static IResult Serve(string name)
    {
        var assembly = typeof(MacbethUiEndpoints).Assembly;
        // Resource names use the platform separator; compare with forward slashes.
        var resource = assembly.GetManifestResourceNames()
            .FirstOrDefault(n => string.Equals(n.Replace('\\', '/'), name, StringComparison.Ordinal));
        var stream = resource is null ? null : assembly.GetManifestResourceStream(resource);
        if (stream is null)
        {
            return Results.NotFound();
        }

        return Results.Stream(stream, ContentType(name));
    }

    private static string ContentType(string name) => Path.GetExtension(name).ToLowerInvariant() switch
    {
        ".html" => "text/html; charset=utf-8",
        ".css" => "text/css; charset=utf-8",
        ".js" => "application/javascript; charset=utf-8",
        ".png" => "image/png",
        _ => "application/octet-stream",
    };
}
