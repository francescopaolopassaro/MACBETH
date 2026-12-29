using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Orchestra;
using Macbeth.Orchestra.Platform;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Integration.Tests;

public sealed class PartitionEndpointTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-part-http", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public async Task Partitioned_topic_is_published_polled_and_committed_over_http()
    {
        using var broker = new MacbethBroker(_root);
        var keys = new ApiKeyStore();
        var admin = keys.Create(ApiRole.Admin);

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(broker);
        builder.Services.AddSingleton(new TopicAcl());
        builder.Services.AddSingleton(keys);
        builder.Services.AddSingleton<ISecretStore>(new InMemorySecretStore());
        builder.Services.AddSingleton<ICommandRunner>(new ProcessCommandRunner());
        await using var app = builder.Build();
        app.MapMacbethOrchestra();
        await app.StartAsync();

        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.First()) };
        http.DefaultRequestHeaders.Add("X-Api-Key", admin);
        (await http.PostAsJsonAsync("/api/v1/partitioned", new { name = "orders", partitions = 2 })).EnsureSuccessStatusCode();
        (await http.PostAsJsonAsync("/api/v1/partitioned/orders/messages", new { key = "k", payload = "hello" })).EnsureSuccessStatusCode();

        const string group = "/api/v1/partitioned/orders/groups/billing";
        var joined = await (await http.PostAsJsonAsync($"{group}/members/a", new { })).Content.ReadFromJsonAsync<JsonElement>();
        var generation = joined.GetProperty("generation").GetInt64();
        var records = await http.GetFromJsonAsync<JsonElement>($"{group}/members/a/records?generation={generation}");
        var record = Assert.Single(records.EnumerateArray());
        Assert.Equal("hello", record.GetProperty("payload").GetString());

        var commit = new { member = "a", generation, partition = record.GetProperty("partition").GetInt32(), nextOffset = 1 };
        (await http.PostAsJsonAsync($"{group}/commit", commit)).EnsureSuccessStatusCode();
        Assert.Equal(0, (await http.GetFromJsonAsync<JsonElement>($"{group}/lag")).GetProperty("lag").GetInt64());

        (await http.PostAsJsonAsync($"{group}/members/b", new { })).EnsureSuccessStatusCode();
        var stale = await http.PostAsJsonAsync($"{group}/commit", commit);
        Assert.Equal(HttpStatusCode.Conflict, stale.StatusCode);

        // Transactions over HTTP.
        var transaction = new { messages = new[] { new { topic = "audit", payload = "a" } }, partitioned = new[] { new { topic = "orders", payload = "t", key = "k" } }, producerId = "web", sequence = 1 };
        var applied = await (await http.PostAsJsonAsync("/api/v1/transactions", transaction)).Content.ReadFromJsonAsync<JsonElement>();
        Assert.False(applied.GetProperty("duplicate").GetBoolean());
        var repeated = await (await http.PostAsJsonAsync("/api/v1/transactions", transaction)).Content.ReadFromJsonAsync<JsonElement>();
        Assert.True(repeated.GetProperty("duplicate").GetBoolean());
        var refused = new { offsets = new[] { new { topic = "orders", group = "billing", member = "a", generation, partition = 0, nextOffset = 0 } } };
        Assert.Equal(HttpStatusCode.Conflict, (await http.PostAsJsonAsync("/api/v1/transactions", refused)).StatusCode);

        // Adding partitions, long polling and metrics.
        var grown = await (await http.PutAsJsonAsync("/api/v1/partitioned/orders/partitions", new { partitions = 4 })).Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(4, grown.GetProperty("partitions").GetInt32());
        Assert.Equal(HttpStatusCode.BadRequest, (await http.PutAsJsonAsync("/api/v1/partitioned/orders/partitions", new { partitions = 1 })).StatusCode);
        (await http.PostAsJsonAsync("/api/v1/queues", new { name = "slow" })).EnsureSuccessStatusCode();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var empty = await (await http.PostAsync("/api/v1/queues/slow/dequeue?waitSeconds=1", null)).Content.ReadFromJsonAsync<JsonElement>();
        // The queue has no rules: it takes what is in the log, so it answers at once or after the wait.
        Assert.True(empty.GetArrayLength() > 0 || clock.ElapsedMilliseconds >= 900);
        var metrics = await http.GetStringAsync("/api/v1/metrics");
        Assert.Contains("macbeth_log_next_offset ", metrics);
        Assert.Contains("macbeth_queue_ready{queue=\"slow\"}", metrics);
        using var anonymous = new HttpClient { BaseAddress = http.BaseAddress };
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/v1/metrics")).StatusCode);

        // Exchanges over HTTP.
        (await http.PostAsJsonAsync("/api/v1/queues", new { name = "eu" })).EnsureSuccessStatusCode();
        (await http.PostAsJsonAsync("/api/v1/exchanges", new { name = "sales", type = "Topic" })).EnsureSuccessStatusCode();
        (await http.PostAsJsonAsync("/api/v1/exchanges/sales/bindings", new { queue = "eu", pattern = "eu/#" })).EnsureSuccessStatusCode();
        var sent = await (await http.PostAsJsonAsync("/api/v1/exchanges/sales/messages", new { routingKey = "eu/it", payload = "x" })).Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(1, sent.GetProperty("queues").GetInt32());
        Assert.Equal(HttpStatusCode.NotFound, (await http.PostAsJsonAsync("/api/v1/exchanges/none/messages", new { routingKey = "a" })).StatusCode);
    }
}
