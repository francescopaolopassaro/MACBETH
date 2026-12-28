using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Services;

/// <summary>Request sent from a client to a service. The body is opaque text (usually JSON).</summary>
public sealed record ServiceRequest(string CorrelationId, string ReplyTo, string Body);

/// <summary>Response from a service. <see cref="Error"/> is set when the handler failed.</summary>
public sealed record ServiceResponse(string CorrelationId, bool Ok, string? Body, string? Error);

/// <summary>
/// Request/reply between microservices over MACBETH queues.
/// <list type="bullet">
/// <item><description>Requests go to <c>svc/{service}/request</c>. Instances of the same service compete for them (load balancing).</description></item>
/// <item><description>Every client owns a reply queue bound to <c>svc/reply/{clientId}</c>, so responses are routed back to the caller.</description></item>
/// <item><description>Messages are leased, so a crashed instance does not lose a request: the lease expires and another instance picks it up.</description></item>
/// </list>
/// Delivery is at least once. Handlers should be idempotent for the same correlation id.
/// </summary>
public static class ServiceTopics
{
    public static string Request(string service) => $"svc/{service}/request";

    public static string Reply(string clientId) => $"svc/reply/{clientId}";
}

/// <summary>Serves requests for one service name. Run several instances to scale out.</summary>
public sealed class ServiceHost
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly MacbethBroker _broker;
    private readonly string _service;
    private readonly Func<ServiceRequest, CancellationToken, Task<string>> _handler;
    private readonly TimeSpan _leaseDuration;

    public ServiceHost(
        MacbethBroker broker,
        string service,
        Func<ServiceRequest, CancellationToken, Task<string>> handler,
        TimeSpan? leaseDuration = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _service = service;
        _handler = handler ?? throw new ArgumentNullException(nameof(handler));
        _leaseDuration = leaseDuration ?? TimeSpan.FromSeconds(30);

        // One queue per service: every instance of this host shares it.
        _broker.CreateQueue(
            $"svc.{service}",
            [new RoutingRule(ExchangeType.Direct, ServiceTopics.Request(service))],
            new QueueOptions { MaxDeliveries = 5, DefaultLeaseDuration = _leaseDuration });
    }

    /// <summary>Processes requests until cancelled. Handler exceptions become error responses, not crashes.</summary>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var queue = _broker.GetQueue($"svc.{_service}")!;
        while (!cancellationToken.IsCancellationRequested)
        {
            var leases = queue.Dequeue(maxCount: 10, leaseDuration: _leaseDuration);
            if (leases.Count == 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), cancellationToken).ConfigureAwait(false);
                continue;
            }

            foreach (var lease in leases)
            {
                var request = JsonSerializer.Deserialize<ServiceRequest>(lease.Message.Payload.Span, Json);
                if (request is null)
                {
                    queue.Ack(lease.Token);
                    continue;
                }

                ServiceResponse response;
                try
                {
                    var body = await _handler(request, cancellationToken).ConfigureAwait(false);
                    response = new ServiceResponse(request.CorrelationId, true, body, null);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    response = new ServiceResponse(request.CorrelationId, false, null, ex.Message);
                }

                _broker.Publish(new MessageEnvelope(
                    request.ReplyTo,
                    JsonSerializer.SerializeToUtf8Bytes(response, Json),
                    DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    request.CorrelationId));
                queue.Ack(lease.Token);
            }
        }
    }
}

/// <summary>Calls a service and waits for its reply. Create one client per calling component.</summary>
public sealed class ServiceClient
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly MacbethBroker _broker;
    private readonly string _clientId;
    private readonly QueueLeaseEngine _replies;

    public ServiceClient(MacbethBroker broker, string clientId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _clientId = clientId;
        _replies = _broker.CreateQueue(
            $"reply.{clientId}",
            [new RoutingRule(ExchangeType.Direct, ServiceTopics.Reply(clientId))],
            new QueueOptions { MaxDeliveries = 1000, DefaultLeaseDuration = TimeSpan.FromSeconds(30) });
    }

    /// <summary>Sends a request and waits up to <paramref name="timeout"/> for the matching reply.</summary>
    public async Task<string> CallAsync(string service, string body, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        var correlationId = Guid.NewGuid().ToString("N");
        var request = new ServiceRequest(correlationId, ServiceTopics.Reply(_clientId), body);

        _broker.Publish(new MessageEnvelope(
            ServiceTopics.Request(service),
            JsonSerializer.SerializeToUtf8Bytes(request, Json),
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            correlationId));

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);

        while (true)
        {
            foreach (var lease in _replies.Dequeue(maxCount: 20))
            {
                var response = JsonSerializer.Deserialize<ServiceResponse>(lease.Message.Payload.Span, Json);
                if (response is not null && response.CorrelationId == correlationId)
                {
                    _replies.Ack(lease.Token);
                    if (!response.Ok)
                    {
                        throw new ServiceCallException(service, response.Error ?? "Unknown error.");
                    }

                    return response.Body ?? string.Empty;
                }

                // Reply for another call of this client: put it back for its own waiter.
                _replies.Nack(lease.Token);
            }

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"No reply from '{service}' within {timeout.TotalSeconds:0.#} seconds.");
            }
        }
    }
}

/// <summary>Raised on the caller side when the remote handler failed.</summary>
public sealed class ServiceCallException(string service, string message)
    : Exception($"Service '{service}' failed: {message}")
{
    public string Service { get; } = service;
}
