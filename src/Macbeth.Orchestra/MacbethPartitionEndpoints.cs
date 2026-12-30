using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

public sealed record CreatePartitionedTopicRequest(string Name, int Partitions);

public sealed record PartitionPublishRequest(string? Payload, string? Key, string? ProducerId, long? Sequence);

public sealed record JoinGroupRequest(int? SessionTimeoutMs);

public sealed record PartitionCommitRequest(string Member, long Generation, int Partition, long NextOffset);

public sealed record DeclareExchangeRequest(string Name, ExchangeType Type);

public sealed record BindingRequest(string Queue, string Pattern);

public sealed record ExchangePublishRequest(string RoutingKey, string? Payload, string? Key);

public sealed record TransactionMessage(string Topic, string? Payload, string? Key);

public sealed record TransactionOffset(string Topic, string Group, string Member, long Generation, int Partition, long NextOffset);

public sealed record AddPartitionsRequest(int Partitions);

/// <summary>Messages (main log and partitioned topics) and group offsets applied together.</summary>
public sealed record TransactionRequest(
    TransactionMessage[]? Messages, TransactionMessage[]? Partitioned, TransactionOffset[]? Offsets, string? ProducerId, long? Sequence);

/// <summary>Partitioned topics and consumer groups. Payloads are UTF-8 text, like the other HTTP endpoints.</summary>
public static class MacbethPartitionEndpoints
{
    public static void MapMacbethExchanges(this RouteGroupBuilder api)
    {
        api.MapPost("/exchanges", ([FromServices] MacbethBroker broker, DeclareExchangeRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                broker.DeclareExchange(request.Name, request.Type);
                return Results.Ok(new { request.Name });
            }));

        api.MapGet("/exchanges", ([FromServices] MacbethBroker broker) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Ok(broker.Exchanges.List().Select(e => new { name = e.Name, type = e.Type }))));

        api.MapPost("/exchanges/{name}/bindings", ([FromServices] MacbethBroker broker, string name, BindingRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                broker.Bind(name, request.Queue, request.Pattern);
                return Results.Ok();
            }));

        api.MapDelete("/exchanges/{name}/bindings", ([FromServices] MacbethBroker broker, string name, string queue, string pattern) =>
            MacbethOrchestraEndpoints.Safe(() => broker.Unbind(name, queue, pattern) ? Results.NoContent() : Results.NotFound()));

        api.MapGet("/exchanges/{name}/bindings", ([FromServices] MacbethBroker broker, string name) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Ok(broker.Exchanges.Bindings(name).Select(b => new { b.Queue, b.Pattern }))));

        api.MapPost("/exchanges/{name}/messages", ([FromServices] MacbethBroker broker, string name, ExchangePublishRequest request) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Accepted(value: new
            {
                queues = broker.PublishToExchange(name, request.RoutingKey, Encoding.UTF8.GetBytes(request.Payload ?? string.Empty), request.Key),
            })));
    }

    public static void MapMacbethPartitions(this RouteGroupBuilder api)
    {
        api.MapPost("/transactions", ([FromServices] MacbethBroker broker, TransactionRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                if (request.ProducerId is not null && request.Sequence is null)
                {
                    throw new ArgumentException("A producerId needs a sequence.");
                }

                var transaction = broker.BeginTransaction();
                foreach (var m in request.Messages ?? [])
                {
                    transaction.Publish(new MessageEnvelope(m.Topic, Encoding.UTF8.GetBytes(m.Payload ?? string.Empty), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), m.Key));
                }

                foreach (var m in request.Partitioned ?? [])
                {
                    transaction.PublishToTopic(m.Topic, Encoding.UTF8.GetBytes(m.Payload ?? string.Empty), m.Key);
                }

                foreach (var o in request.Offsets ?? [])
                {
                    transaction.CommitOffset(o.Topic, o.Group, o.Member, o.Generation, o.Partition, o.NextOffset);
                }

                return Results.Ok(transaction.Commit(request.ProducerId, request.Sequence ?? 0));
            }));

        api.MapPost("/partitioned", ([FromServices] MacbethBroker broker, CreatePartitionedTopicRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                var topic = broker.CreatePartitionedTopic(request.Name, request.Partitions);
                return Results.Ok(new { request.Name, partitions = topic.PartitionCount });
            }));

        api.MapGet("/partitioned", ([FromServices] MacbethBroker broker) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Ok(broker.ListPartitionedTopics())));

        api.MapPost("/partitioned/{name}/messages", ([FromServices] MacbethBroker broker, string name, PartitionPublishRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                if (request.ProducerId is not null && request.Sequence is null)
                {
                    throw new ArgumentException("A producerId needs a sequence.");
                }

                var envelope = new MessageEnvelope(name, Encoding.UTF8.GetBytes(request.Payload ?? string.Empty), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), request.Key);
                return Results.Accepted(value: Topic(broker, name).Publish(envelope, request.ProducerId, request.Sequence ?? 0));
            }));

        api.MapPost("/partitioned/{name}/groups/{group}/members/{member}", ([FromServices] MacbethBroker broker, string name, string group, string member, JoinGroupRequest request) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Ok(Topic(broker, name).Join(
                group, member, request.SessionTimeoutMs is { } ms ? TimeSpan.FromMilliseconds(Math.Min(ms, 3_600_000)) : null))));

        api.MapDelete("/partitioned/{name}/groups/{group}/members/{member}", ([FromServices] MacbethBroker broker, string name, string group, string member) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                Topic(broker, name).Leave(group, member);
                return Results.NoContent();
            }));

        // Polling counts as a heartbeat.
        api.MapGet("/partitioned/{name}/groups/{group}/members/{member}/records", ([FromServices] MacbethBroker broker, string name, string group, string member, long generation, int? max, int? waitSeconds, CancellationToken ct) =>
            MacbethOrchestraEndpoints.SafeAsync(async () => Results.Ok((await Topic(broker, name).PollAsync(group, member, generation, Math.Clamp(max ?? 100, 0, 10_000), TimeSpan.FromSeconds(Math.Clamp(waitSeconds ?? 0, 0, 30)), ct)).Select(m => new
            {
                partition = m.Partition,
                offset = m.Record.Offset,
                key = m.Record.Envelope.Key,
                timestampMs = m.Record.Envelope.TimestampMs,
                payload = Encoding.UTF8.GetString(m.Record.Envelope.Payload.Span),
            }))));

        // Adds partitions (never removes them).
        api.MapPut("/partitioned/{name}/partitions", ([FromServices] MacbethBroker broker, string name, AddPartitionsRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                Topic(broker, name).AddPartitions(request.Partitions);
                return Results.Ok(new { partitions = Topic(broker, name).PartitionCount });
            }));

        api.MapPost("/partitioned/{name}/groups/{group}/commit", ([FromServices] MacbethBroker broker, string name, string group, PartitionCommitRequest request) =>
            MacbethOrchestraEndpoints.Safe(() =>
            {
                Topic(broker, name).Commit(group, request.Member, request.Generation, request.Partition, request.NextOffset);
                return Results.Ok(new { committed = request.NextOffset });
            }));

        api.MapGet("/partitioned/{name}/groups/{group}/lag", ([FromServices] MacbethBroker broker, string name, string group) =>
            MacbethOrchestraEndpoints.Safe(() => Results.Ok(new { lag = Topic(broker, name).Lag(group) })));
    }

    private static PartitionedTopic Topic(MacbethBroker broker, string name) =>
        broker.GetPartitionedTopic(name) ?? throw new KeyNotFoundException($"Partitioned topic '{name}' does not exist.");
}
