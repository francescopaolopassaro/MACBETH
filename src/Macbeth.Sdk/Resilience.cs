namespace Macbeth.Sdk;

/// <summary>Retry with exponential backoff and full jitter. Use it around any call that may fail transiently.</summary>
public sealed class RetryPolicy
{
    public int MaxAttempts { get; }
    public TimeSpan BaseDelay { get; }
    public TimeSpan MaxDelay { get; }
    private readonly Random _random;

    public RetryPolicy(int maxAttempts = 5, TimeSpan? baseDelay = null, TimeSpan? maxDelay = null, Random? random = null)
    {
        if (maxAttempts < 1) throw new ArgumentOutOfRangeException(nameof(maxAttempts), "maxAttempts must be at least 1.");
        MaxAttempts = maxAttempts;
        BaseDelay = baseDelay ?? TimeSpan.FromMilliseconds(200);
        MaxDelay = maxDelay ?? TimeSpan.FromSeconds(10);
        _random = random ?? Random.Shared;
    }

    /// <summary>Delay before retry number <paramref name="retry"/> (1 = first retry). Full jitter: a random value up to the exponential cap.</summary>
    public TimeSpan DelayFor(int retry)
    {
        var cap = Math.Min(MaxDelay.TotalMilliseconds, BaseDelay.TotalMilliseconds * Math.Pow(2, retry - 1));
        return TimeSpan.FromMilliseconds(_random.NextDouble() * cap);
    }

    /// <summary>Runs <paramref name="operation"/> until it succeeds, or the attempts run out. Only exceptions for which <paramref name="isTransient"/> returns true are retried.</summary>
    public async Task<T> ExecuteAsync<T>(Func<CancellationToken, Task<T>> operation, Func<Exception, bool>? isTransient = null, CancellationToken ct = default)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await operation(ct);
            }
            catch (Exception ex) when (attempt < MaxAttempts && (isTransient?.Invoke(ex) ?? ex is IOException or TimeoutException or System.Net.Sockets.SocketException or HttpRequestException))
            {
                await Task.Delay(DelayFor(attempt), ct);
            }
        }
    }

    public Task ExecuteAsync(Func<CancellationToken, Task> operation, Func<Exception, bool>? isTransient = null, CancellationToken ct = default) =>
        ExecuteAsync<bool>(async token => { await operation(token); return true; }, isTransient, ct);
}

/// <summary>Token bucket rate limiter: up to <c>burst</c> operations at once, refilled at <c>perSecond</c>. Thread-safe.</summary>
public sealed class RateLimiter
{
    private readonly object _gate = new();
    private readonly double _capacity;
    private readonly double _perSecond;
    private double _tokens;
    private long _lastTicks;
    private readonly Func<long> _clock;

    public RateLimiter(double perSecond, int burst, Func<long>? clockTicks = null)
    {
        if (perSecond <= 0) throw new ArgumentOutOfRangeException(nameof(perSecond));
        if (burst < 1) throw new ArgumentOutOfRangeException(nameof(burst));
        _perSecond = perSecond;
        _capacity = burst;
        _tokens = burst;
        _clock = clockTicks ?? (() => Environment.TickCount64 * TimeSpan.TicksPerMillisecond);
        _lastTicks = _clock();
    }

    /// <summary>Takes one token if available. Returns false when the caller must wait.</summary>
    public bool TryAcquire()
    {
        lock (_gate)
        {
            Refill();
            if (_tokens < 1) return false;
            _tokens -= 1;
            return true;
        }
    }

    /// <summary>Waits until a token is available, then takes it.</summary>
    public async Task AcquireAsync(CancellationToken ct = default)
    {
        while (true)
        {
            TimeSpan wait;
            lock (_gate)
            {
                Refill();
                if (_tokens >= 1)
                {
                    _tokens -= 1;
                    return;
                }
                wait = TimeSpan.FromSeconds((1 - _tokens) / _perSecond);
            }
            await Task.Delay(wait, ct);
        }
    }

    private void Refill()
    {
        var now = _clock();
        var elapsedSeconds = (now - _lastTicks) / (double)TimeSpan.TicksPerSecond;
        if (elapsedSeconds > 0)
        {
            _tokens = Math.Min(_capacity, _tokens + elapsedSeconds * _perSecond);
            _lastTicks = now;
        }
    }
}
