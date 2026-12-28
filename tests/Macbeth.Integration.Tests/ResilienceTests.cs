using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class ResilienceTests
{
    [Fact]
    public async Task Retry_succeeds_after_transient_failures_and_stops_on_permanent_ones()
    {
        var policy = new RetryPolicy(maxAttempts: 4, baseDelay: TimeSpan.FromMilliseconds(1), maxDelay: TimeSpan.FromMilliseconds(2));
        var calls = 0;
        var result = await policy.ExecuteAsync(_ =>
        {
            calls++;
            if (calls < 3) throw new TimeoutException();
            return Task.FromResult(calls);
        });
        Assert.Equal(3, result);
        Assert.Equal(3, calls);

        var permanent = 0;
        await Assert.ThrowsAsync<ArgumentException>(() => policy.ExecuteAsync(_ =>
        {
            permanent++;
            throw new ArgumentException("bad");
        }));
        Assert.Equal(1, permanent);

        var exhausted = 0;
        await Assert.ThrowsAsync<TimeoutException>(() => policy.ExecuteAsync(_ =>
        {
            exhausted++;
            throw new TimeoutException();
        }));
        Assert.Equal(4, exhausted);
    }

    [Fact]
    public void Backoff_delay_is_bounded_by_the_cap()
    {
        var policy = new RetryPolicy(maxAttempts: 10, baseDelay: TimeSpan.FromMilliseconds(100), maxDelay: TimeSpan.FromMilliseconds(500), random: new Random(7));
        for (var retry = 1; retry <= 8; retry++)
        {
            Assert.InRange(policy.DelayFor(retry).TotalMilliseconds, 0, 500);
        }
    }

    [Fact]
    public async Task Rate_limiter_allows_a_burst_then_refills_at_the_set_rate()
    {
        long now = 0;
        var limiter = new RateLimiter(perSecond: 10, burst: 3, clockTicks: () => now);
        Assert.True(limiter.TryAcquire());
        Assert.True(limiter.TryAcquire());
        Assert.True(limiter.TryAcquire());
        Assert.False(limiter.TryAcquire());

        now += TimeSpan.TicksPerSecond / 10; // 100 ms later: one token back
        Assert.True(limiter.TryAcquire());
        Assert.False(limiter.TryAcquire());

        now += TimeSpan.TicksPerSecond * 10; // long idle: capped at the burst size
        Assert.True(limiter.TryAcquire());
        Assert.True(limiter.TryAcquire());
        Assert.True(limiter.TryAcquire());
        Assert.False(limiter.TryAcquire());

        // With the real clock, one token is available at once, so AcquireAsync returns.
        var real = new RateLimiter(perSecond: 1000, burst: 1);
        await real.AcquireAsync(new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token);

        // A stopped clock never refills, so waiting must end when the caller cancels.
        var stuck = new RateLimiter(perSecond: 10, burst: 1, clockTicks: () => 0);
        Assert.True(stuck.TryAcquire());
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stuck.AcquireAsync(cts.Token));
    }
}
