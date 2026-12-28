using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class SpillingPublisherTests
{
    private static RetryPolicy FastRetry() => new(maxAttempts: 2, baseDelay: TimeSpan.FromMilliseconds(1), maxDelay: TimeSpan.FromMilliseconds(1));

    [Fact]
    public async Task Unavailable_target_spills_to_overflow_and_is_not_dropped()
    {
        var spilled = new List<string>();
        var publisher = new SpillingPublisher(
            send: (_, _, _) => throw new TimeoutException("target saturated"),
            spill: (topic, _, _) => { spilled.Add(topic); return Task.CompletedTask; },
            retry: FastRetry(),
            maxSpilled: 5);

        Assert.False(await publisher.PublishAsync("orders/created", [1]));
        Assert.Equal(["orders/created"], spilled);
        Assert.Equal(1, publisher.Spilled);
    }

    [Fact]
    public async Task Healthy_target_publishes_directly_without_overflow()
    {
        var sent = 0;
        var publisher = new SpillingPublisher(
            send: (_, _, _) => { sent++; return Task.CompletedTask; },
            spill: (_, _, _) => throw new InvalidOperationException("must not spill"),
            retry: FastRetry());

        Assert.True(await publisher.PublishAsync("t", [1]));
        Assert.Equal(1, sent);
        Assert.Equal(0, publisher.Spilled);
    }

    [Fact]
    public async Task Full_overflow_refuses_new_messages_instead_of_growing_forever()
    {
        var publisher = new SpillingPublisher(
            send: (_, _, _) => throw new TimeoutException(),
            spill: (_, _, _) => Task.CompletedTask,
            retry: FastRetry(),
            maxSpilled: 2);

        Assert.False(await publisher.PublishAsync("t", [1]));
        Assert.False(await publisher.PublishAsync("t", [2]));
        await Assert.ThrowsAsync<InvalidOperationException>(() => publisher.PublishAsync("t", [3]));
        Assert.Equal(2, publisher.Spilled);

        publisher.MarkDrained();
        Assert.False(await publisher.PublishAsync("t", [4]));
    }
}
