namespace Macbeth.Sdk;

/// <summary>
/// Drains the overflow queue back into the real target. Each leased message is delivered, then acked.
/// If delivery fails, the message is nacked with a delay, so it is retried later and never lost.
/// </summary>
public sealed class OverflowDrainer
{
    private readonly MacbethQueueClient _queue;
    private readonly string _queueName;
    private readonly Func<string, byte[], CancellationToken, Task> _deliver;
    private readonly SpillingPublisher? _publisher;

    public OverflowDrainer(MacbethQueueClient queue, string queueName, Func<string, byte[], CancellationToken, Task> deliver, SpillingPublisher? publisher = null)
    {
        _queue = queue ?? throw new ArgumentNullException(nameof(queue));
        _queueName = queueName ?? throw new ArgumentNullException(nameof(queueName));
        _deliver = deliver ?? throw new ArgumentNullException(nameof(deliver));
        _publisher = publisher;
    }

    /// <summary>Runs one pass: leases up to <paramref name="batch"/> messages and handles each. Returns how many were delivered.</summary>
    public async Task<int> DrainOnceAsync(int batch = 50, int retryDelaySeconds = 5, CancellationToken ct = default)
    {
        var leases = await _queue.DequeueAsync(_queueName, batch, ct: ct);
        var delivered = 0;
        foreach (var lease in leases)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                await _deliver(lease.Topic, System.Text.Encoding.UTF8.GetBytes(lease.Payload), ct);
                await _queue.AckAsync(_queueName, lease.Token, ct);
                _publisher?.MarkDrained();
                delivered++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Shutting down: the lease expires on its own and the message comes back.
                throw;
            }
            catch (Exception)
            {
                await _queue.NackAsync(_queueName, lease.Token, retryDelaySeconds, ct);
            }
        }
        return delivered;
    }

    /// <summary>Keeps draining until the queue is empty or the token is cancelled. Waits <paramref name="idle"/> when there is nothing to do.</summary>
    public async Task RunAsync(int batch = 50, TimeSpan? idle = null, CancellationToken ct = default)
    {
        var wait = idle ?? TimeSpan.FromSeconds(1);
        while (!ct.IsCancellationRequested)
        {
            var n = await DrainOnceAsync(batch, ct: ct);
            if (n == 0) await Task.Delay(wait, ct);
        }
    }
}
