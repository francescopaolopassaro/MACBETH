using System.Net;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class UiTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-ui", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    [Fact]
    public async Task Cluster_page_and_its_script_are_served_from_embedded_resources()
    {
        using var broker = new MacbethBroker(_root);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        await using var app = builder.Build();
        app.MapMacbethUi();
        await app.StartAsync();

        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        var page = await http.GetAsync("/cluster.html");
        Assert.Equal(HttpStatusCode.OK, page.StatusCode);
        Assert.Equal("text/html", page.Content.Headers.ContentType!.MediaType);
        Assert.Contains("MACBETH", await page.Content.ReadAsStringAsync());

        var script = await http.GetAsync("/dashboard/macbeth-cluster.js");
        Assert.Equal(HttpStatusCode.OK, script.StatusCode);

        // Only embedded files are served.
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/dashboard/..%2Fsecret.txt")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/dashboard/missing.js")).StatusCode);
    }
}
