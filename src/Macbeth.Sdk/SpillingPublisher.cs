namespace Macbeth.Sdk;

/// <summary>
/// Publishes with retry. When the target stays unavailable, the message is moved to an overflow queue instead of being dropped.
/// The overflow is bounded: when it is full, the call fails loudly so the caller can slow down or stop producing.
/// </summary>
public sealed class SpillingPublisher
{
    private readonly Func<string, byte[], CancellationToken, Task> _send;
    private readonly Func<string, byte[], CancellationToken, Task> _spill;
    private readonly RetryPolicy _retry;
    private readonly int _maxSpilled;
    private int _spilled;

    public SpillingPublisher(
        Func<string, byte[], CancellationToken, Task> send,
        Func<string, byte[], CancellationToken, Task> spill,
        RetryPolicy? retry = null,
        int maxSpilled = 10_000)
    {
        _send = send ?? throw new ArgumentNullException(nameof(send));
        _spill = spill ?? throw new ArgumentNullException(nameof(spill));
        _retry = retry ?? new RetryPolicy(maxAttempts: 3);
        if (maxSpilled < 1) throw new ArgumentOutOfRangeException(nameof(maxSpilled));
        _maxSpilled = maxSpilled;
    }

    /// <summary>Messages currently waiting in the overflow queue (not yet confirmed by the queue).</summary>
    public int Spilled => Volatile.Read(ref _spilled);

    /// <summary>Returns true when the message was published directly, false when it was moved to the overflow queue.</summary>
    public async Task<bool> PublishAsync(string topic, byte[] payload, CancellationToken ct = default)
    {
        try
        {
            await _retry.ExecuteAsync(token => _send(topic, payload, token), ct: ct);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (Interlocked.Increment(ref _spilled) > _maxSpilled)
            {
                Interlocked.Decrement(ref _spilled);
                throw new InvalidOperationException($"Overflow is full ({_maxSpilled} messages). Slow down the producer or restore the target.", ex);
            }

            try
            {
                await _spill(topic, payload, ct);
            }
            catch
            {
                Interlocked.Decrement(ref _spilled);
                throw;
            }
            return false;
        }
    }

    /// <summary>Called by a drain worker after the overflow message was delivered to its real target.</summary>
    public void MarkDrained()
    {
        if (Interlocked.Decrement(ref _spilled) < 0) Interlocked.Exchange(ref _spilled, 0);
    }
}
