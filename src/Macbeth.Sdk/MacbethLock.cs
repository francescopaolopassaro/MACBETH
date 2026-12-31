namespace Macbeth.Sdk;

/// <summary>A distributed lock held by this process, renewed at a third of its time to live until disposed.</summary>
public sealed class MacbethLock : IAsyncDisposable
{
    private readonly MacbethRustClient _client;
    private readonly string _tenant;
    private readonly string _owner;
    private readonly CancellationTokenSource _stop = new();
    private readonly CancellationTokenSource _lost = new();
    private readonly Task _renewing;

    internal MacbethLock(MacbethRustClient client, string tenant, string name, string owner, TimeSpan ttl, long token)
    {
        _client = client;
        _tenant = tenant;
        _owner = owner;
        Name = name;
        Token = token;
        _renewing = RenewAsync(ttl);
    }

    public string Name { get; }

    /// <summary>The fencing token: what the lock protects should refuse a token lower than one it has seen.</summary>
    public long Token { get; }

    /// <summary>Cancelled when the lock may no longer be held: a renewal failed, or another took it.</summary>
    public CancellationToken Lost => _lost.Token;

    private async Task RenewAsync(TimeSpan ttl)
    {
        try
        {
            while (true)
            {
                await Task.Delay(ttl / 3, _stop.Token).ConfigureAwait(false);
                // Another token means the lock expired in between, and someone else may have had it.
                if (await _client.TryLockAsync(_tenant, Name, _owner, ttl, default, _stop.Token).ConfigureAwait(false) != Token) break;
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            return;
        }
        catch (Exception e) when (e is IOException or InvalidOperationException or ObjectDisposedException)
        {
            // cannot tell: treated as lost
        }

        await _lost.CancelAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        await _renewing.ConfigureAwait(false);
        try
        {
            await _client.UnlockAsync(_tenant, Name, _owner).ConfigureAwait(false);
        }
        catch (Exception e) when (e is IOException or InvalidOperationException or ObjectDisposedException)
        {
            // it expires by itself
        }
    }
}
