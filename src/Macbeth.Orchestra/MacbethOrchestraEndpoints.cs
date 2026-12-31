using System.Text;
using Macbeth.Core;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using Macbeth.Storage.Log;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Macbeth.Orchestra;

public sealed record PublishRequest(string Topic, string? Payload, string? Key, bool Retain);

public sealed record CreateStreamRequest(string Name, List<RoutingRule>? Rules);

[method: System.Text.Json.Serialization.JsonConstructor]
public sealed record CreateQueueRequest(string Name, List<RoutingRule>? Rules, int? MaxDeliveries, int? LeaseSeconds, int? MessageTtlSeconds = null, int? MaxLength = null, string? Overflow = null)
{
    // The signatures of 0.2.1, kept for code compiled against it.
    public CreateQueueRequest(string Name, List<RoutingRule>? Rules, int? MaxDeliveries, int? LeaseSeconds, int? MessageTtlSeconds, int? MaxLength)
        : this(Name, Rules, MaxDeliveries, LeaseSeconds, MessageTtlSeconds, MaxLength, null)
    {
    }

    public void Deconstruct(out string name, out List<RoutingRule>? rules, out int? maxDeliveries, out int? leaseSeconds, out int? messageTtlSeconds, out int? maxLength) =>
        (name, rules, maxDeliveries, leaseSeconds, messageTtlSeconds, maxLength) = (Name, Rules, MaxDeliveries, LeaseSeconds, MessageTtlSeconds, MaxLength);
}

public sealed record CommitRequest(string Group, long NextOffset);

public sealed record SeekRequest(string Group, long TimestampMs);

public sealed record AckRequest(string Token);

public sealed record NackRequest(string Token, int DelaySeconds);

public sealed record AclRequest(string User, AclAction Action, string TopicFilter, bool Allow);

/// <summary>
/// HTTP Control Plane for MACBETH, mapped with <c>app.MapMacbethOrchestra()</c>.
/// Payloads are UTF-8 text in this version; binary payloads will use base64 in a later release.
/// </summary>
public static class MacbethOrchestraEndpoints
{
    public static IEndpointRouteBuilder MapMacbethOrchestra(this IEndpointRouteBuilder app, string prefix = "/api/v1")
    {
        var api = app.MapGroup(prefix);

        // Every endpoint in the group needs an API key or a login session. Readers may GET; admins may change state.
        api.AddEndpointFilter(MacbethAuthFilter.AuthorizeAsync);

        api.MapMacbethSecrets();
        api.MapMacbethUsers();
        api.MapMacbethPlatform();
        api.MapMacbethServices();
        api.MapMacbethPartitions();
        api.MapMacbethExchanges();

        app.MapGet(prefix + "/health", ([FromServices] MacbethBroker broker) => Safe(() => Results.Ok(new
        {
            status = "ok",
            logNextOffset = broker.Log.NextOffset,
            streams = broker.ListStreams(),
            queues = broker.ListQueues(),
        })));

        api.MapGet("/metrics", ([FromServices] MacbethBroker broker, IServiceProvider services) => Results.Text(BuildMetrics(broker, services.GetService<MqttServer>()), "text/plain; version=0.0.4"));

        // The last hour, for the charts. Sampling starts with the server.
        var history = new Lazy<MetricsHistory>(() => new MetricsHistory(
            app.ServiceProvider.GetRequiredService<MacbethBroker>(), app.ServiceProvider.GetService<MqttServer>()));
        if (app is Microsoft.AspNetCore.Builder.WebApplication web)
        {
            web.Lifetime.ApplicationStarted.Register(() => _ = history.Value);
            web.Lifetime.ApplicationStopping.Register(() => { if (history.IsValueCreated) history.Value.Dispose(); });
        }

        api.MapGet("/metrics/history", () => Results.Ok(history.Value.Samples));

        // ---- messages ----
        api.MapPost("/messages", ([FromServices] MacbethBroker broker, PublishRequest request) => Safe(() =>
        {
            var envelope = new MessageEnvelope(
                request.Topic,
                Encoding.UTF8.GetBytes(request.Payload ?? string.Empty),
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                request.Key);
            var offset = broker.Publish(envelope, request.Retain);
            return Results.Accepted(value: new { offset });
        }));

        api.MapGet("/retained", ([FromServices] MacbethBroker broker, string? filter) => Safe(() =>
            Results.Ok(broker.GetRetained(filter ?? "#").Select(MapEnvelope))));

        // ---- streams ----
        api.MapPost("/streams", ([FromServices] MacbethBroker broker, CreateStreamRequest request) => Safe(() =>
        {
            broker.CreateStream(request.Name, request.Rules);
            return Results.Created($"{prefix}/streams/{request.Name}", new { request.Name });
        }));

        api.MapGet("/streams", ([FromServices] MacbethBroker broker) => Safe(() => Results.Ok(broker.ListStreams())));

        api.MapGet("/streams/{name}/read", ([FromServices] MacbethBroker broker, string name, string group, int? max) => Safe(() =>
        {
            var stream = broker.GetStream(name) ?? throw new KeyNotFoundException($"Stream '{name}' does not exist.");
            var batch = stream.Read(group, max ?? 100);
            return Results.Ok(new { records = batch.Records.Select(MapRecord), nextOffset = batch.NextOffset });
        }));

        api.MapGet("/streams/{name}/groups", ([FromServices] MacbethBroker broker, string name) => Safe(() =>
        {
            var stream = broker.GetStream(name) ?? throw new KeyNotFoundException($"Stream '{name}' does not exist.");
            return Results.Ok(stream.ListGroups().Select(g => new { group = g, committed = stream.GetCommitted(g), lag = stream.Lag(g) }));
        }));

        api.MapPost("/streams/{name}/commit", ([FromServices] MacbethBroker broker, string name, CommitRequest request) => Safe(() =>
        {
            var stream = broker.GetStream(name) ?? throw new KeyNotFoundException($"Stream '{name}' does not exist.");
            stream.Commit(request.Group, request.NextOffset);
            return Results.Ok(new { committed = request.NextOffset });
        }));

        api.MapPost("/streams/{name}/seek", ([FromServices] MacbethBroker broker, string name, SeekRequest request) => Safe(() =>
        {
            var stream = broker.GetStream(name) ?? throw new KeyNotFoundException($"Stream '{name}' does not exist.");
            return Results.Ok(new { offset = stream.SeekToTimestamp(request.Group, request.TimestampMs) });
        }));

        // ---- queues ----
        api.MapPost("/queues", ([FromServices] MacbethBroker broker, CreateQueueRequest request) => Safe(() =>
        {
            broker.CreateQueue(request.Name, request.Rules, OptionsOf(request));
            return Results.Created($"{prefix}/queues/{request.Name}", new { request.Name });
        }));

        // Replaces the options of a queue (not its rules): what is left out goes back to its default.
        api.MapPut("/queues/{name}", ([FromServices] MacbethBroker broker, string name, CreateQueueRequest request) => Safe(() =>
        {
            var options = OptionsOf(request) with { DeadLetterTopic = broker.GetQueue(name)?.Options.DeadLetterTopic };
            return broker.SetQueueOptions(name, options) ? Results.Ok(new { name }) : Results.NotFound(new { error = "no such queue" });
        }));

        api.MapGet("/queues", ([FromServices] MacbethBroker broker) => Safe(() => Results.Ok(broker.ListQueues())));

        api.MapGet("/queues/{name}/stats", ([FromServices] MacbethBroker broker, string name) => Safe(() =>
        {
            var queue = broker.GetQueue(name) ?? throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            queue.CatchUp(); // count also what no consumer has asked for yet
            var s = queue.Stats();
            return Results.Ok(new { s.Watermark, s.Cursor, s.Ready, s.InFlight, s.Delayed, s.DoneAboveWatermark, dead = broker.DeadLetterCount(name) });
        }));

        api.MapPost("/queues/{name}/dequeue", ([FromServices] MacbethBroker broker, string name, int? max, int? leaseSeconds, int? waitSeconds, CancellationToken ct) => SafeAsync(async () =>
        {
            var queue = broker.GetQueue(name) ?? throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            var leases = await queue.DequeueAsync(max ?? 1, TimeSpan.FromSeconds(Math.Clamp(waitSeconds ?? 0, 0, 30)),
                leaseSeconds.HasValue ? TimeSpan.FromSeconds(leaseSeconds.Value) : null, ct);
            return Results.Ok(leases.Select(l => new
            {
                token = l.Token,
                offset = l.Offset,
                topic = l.Message.Topic,
                payload = Encoding.UTF8.GetString(l.Message.Payload.Span),
                key = l.Message.Key,
                attempt = l.Attempt,
                expiresAtMs = l.ExpiresAtMs,
            }));
        }));

        api.MapPost("/queues/{name}/ack", ([FromServices] MacbethBroker broker, string name, AckRequest request) => Safe(() =>
        {
            var queue = broker.GetQueue(name) ?? throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            return Results.Ok(new { acked = queue.Ack(request.Token) });
        }));

        api.MapPost("/queues/{name}/nack", ([FromServices] MacbethBroker broker, string name, NackRequest request) => Safe(() =>
        {
            var queue = broker.GetQueue(name) ?? throw new KeyNotFoundException($"Queue '{name}' does not exist.");
            return Results.Ok(new { nacked = queue.Nack(request.Token, TimeSpan.FromSeconds(Math.Max(0, request.DelaySeconds))) });
        }));

        api.MapGet("/queues/{name}/dlq", ([FromServices] MacbethBroker broker, string name, long? from, int? max) => Safe(() =>
            Results.Ok(broker.ReadDeadLetters(name, from ?? 0, max ?? 100).Select(MapRecord))));

        api.MapPost("/queues/{name}/dlq/replay", ([FromServices] MacbethBroker broker, string name, int? max) => Safe(() =>
            Results.Ok(new { replayed = broker.ReplayDeadLetters(name, max ?? 1000) })));

        // ---- ACL ----
        api.MapGet("/acl", ([FromServices] TopicAcl acl) => Results.Ok(acl.List()));

        // Changes go through the broker when the list is the one it keeps and replicates.
        api.MapPost("/acl", ([FromServices] MacbethBroker broker, [FromServices] TopicAcl acl, AclRequest request) => Safe(() =>
        {
            var rule = new AclRule(request.User, request.Action, request.TopicFilter, request.Allow);
            if (ReferenceEquals(broker.Acl, acl)) broker.AddAclRule(rule);
            else acl.Add(rule);
            return Results.Created($"{prefix}/acl", new { request.User, request.Action, request.TopicFilter });
        }));

        api.MapDelete("/acl", ([FromServices] MacbethBroker broker, [FromServices] TopicAcl acl, string user, AclAction action, string topicFilter) => Safe(() =>
            Results.Ok(new { removed = ReferenceEquals(broker.Acl, acl) ? broker.RemoveAclRules(user, action, topicFilter) : acl.Remove(user, action, topicFilter) })));

        // ---- maintenance ----
        api.MapPost("/admin/maintenance", ([FromServices] MacbethBroker broker) => Safe(() =>
        {
            var reclaimed = broker.ReclaimExpiredLeases();
            var removed = broker.ApplyRetention();
            return Results.Ok(new { reclaimedLeases = reclaimed, segmentsRemoved = removed });
        }));

        return app;
    }

    /// <summary><see cref="Safe"/> for an action that has to wait.</summary>
    internal static async Task<IResult> SafeAsync(Func<Task<IResult>> action)
    {
        try
        {
            return await action();
        }
        catch (Exception ex)
        {
            var captured = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex);
            return Safe(() =>
            {
                captured.Throw();
                throw ex;
            });
        }
    }

    private static QueueOptions OptionsOf(CreateQueueRequest request) => new()
    {
        MaxDeliveries = request.MaxDeliveries ?? 5,
        DefaultLeaseDuration = TimeSpan.FromSeconds(request.LeaseSeconds ?? 30),
        MessageTtl = request.MessageTtlSeconds is > 0 and var ttl ? TimeSpan.FromSeconds(ttl) : null,
        MaxLength = request.MaxLength,
        RejectWhenFull = request.Overflow switch
        {
            null or "drop" => false,
            "reject" => true,
            _ => throw new ArgumentException("overflow is drop or reject."),
        },
    };

    internal static IResult Safe(Func<IResult> action)
    {
        try
        {
            return action();
        }
        catch (KeyNotFoundException ex)
        {
            return Results.NotFound(new { error = ex.Message });
        }
        catch (ArgumentException ex)
        {
            return Results.BadRequest(new { error = ex.Message });
        }
        catch (GroupRebalanceException ex)
        {
            return Results.Conflict(new { error = ex.Message });
        }
        catch (Macbeth.Delivery.Replication.NotLeaderException ex)
        {
            return Results.Json(new { error = ex.Message, leader = ex.Leader }, statusCode: StatusCodes.Status503ServiceUnavailable);
        }
        catch (TimeoutException ex)
        {
            return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status504GatewayTimeout);
        }
        catch (NotSupportedException ex)
        {
            return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status501NotImplemented);
        }
        catch (ObjectDisposedException)
        {
            return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
        }
    }

    private static object MapRecord(LogRecord record) => new
    {
        offset = record.Offset,
        topic = record.Envelope.Topic,
        key = record.Envelope.Key,
        timestampMs = record.Envelope.TimestampMs,
        payload = Encoding.UTF8.GetString(QueuedPayload.Body(record.Envelope.Payload).Span),
    };

    private static object MapEnvelope(MessageEnvelope envelope) => new
    {
        topic = envelope.Topic,
        key = envelope.Key,
        timestampMs = envelope.TimestampMs,
        payload = Encoding.UTF8.GetString(QueuedPayload.Body(envelope.Payload).Span),
    };

    private static string BuildMetrics([FromServices] MacbethBroker broker, MqttServer? mqtt)
    {
        var sb = new StringBuilder();
        sb.Append("# TYPE macbeth_log_next_offset gauge\n");
        sb.Append("macbeth_log_next_offset ").Append(broker.Log.NextOffset).Append('\n');
        sb.Append("# TYPE macbeth_streams gauge\n");
        sb.Append("macbeth_streams ").Append(broker.ListStreams().Count).Append('\n');

        foreach (var name in broker.ListQueues())
        {
            var queue = broker.GetQueue(name);
            if (queue is null)
            {
                continue;
            }

            queue.CatchUp();
            var stats = queue.Stats();
            sb.Append("macbeth_queue_ready{queue=\"").Append(name).Append("\"} ").Append(stats.Ready).Append('\n');
            sb.Append("macbeth_queue_inflight{queue=\"").Append(name).Append("\"} ").Append(stats.InFlight).Append('\n');
            sb.Append("macbeth_queue_delayed{queue=\"").Append(name).Append("\"} ").Append(stats.Delayed).Append('\n');
            sb.Append("macbeth_queue_dead{queue=\"").Append(name).Append("\"} ").Append(broker.DeadLetterCount(name)).Append('\n');
            sb.Append("macbeth_queue_watermark{queue=\"").Append(name).Append("\"} ").Append(stats.Watermark).Append('\n');
        }

        foreach (var name in broker.ListStreams())
        {
            if (broker.GetStream(name) is not { } stream) continue;
            foreach (var group in stream.ListGroups())
            {
                sb.Append("macbeth_group_lag{group=\"").Append(group).Append("\",stream=\"").Append(name).Append("\"} ").Append(stream.Lag(group)).Append('\n');
            }
        }

        sb.Append("# TYPE macbeth_log_bytes gauge\nmacbeth_log_bytes ").Append(broker.Log.TotalBytes).Append('\n');
        foreach (var name in broker.ListPartitionedTopics())
        {
            if (broker.GetPartitionedTopic(name) is not { } topic) continue;
            sb.Append("macbeth_partitioned_bytes{topic=\"").Append(name).Append("\"} ").Append(topic.TotalBytes).Append('\n');
            foreach (var group in topic.ListGroups())
            {
                sb.Append("macbeth_partition_lag{topic=\"").Append(name).Append("\",group=\"").Append(group).Append("\"} ").Append(topic.Lag(group)).Append('\n');
            }
        }

        if (broker.Cluster is { } cluster)
        {
            sb.Append("macbeth_cluster_leader ").Append(cluster.Role == Macbeth.Delivery.Replication.RaftRole.Leader ? 1 : 0).Append('\n');
        }

        if (mqtt is not null)
        {
            sb.Append("macbeth_mqtt_sessions ").Append(mqtt.ActiveSessions).Append('\n');
        }

        return sb.ToString();
    }
}
