namespace Macbeth.Sdk;

/// <summary>Snapshot of a bulk publish: how many messages are done, how many failed, and the estimated time left.</summary>
public sealed record BulkProgress(int Done, int Failed, int? Total, double? Percent, TimeSpan Elapsed, TimeSpan? Remaining)
{
    /// <summary>Builds a snapshot. Percent and remaining time are null when the total is unknown.</summary>
    public static BulkProgress Create(int done, int failed, int total, DateTimeOffset started)
    {
        var elapsed = DateTimeOffset.UtcNow - started;
        if (total <= 0)
        {
            return new BulkProgress(done, failed, null, null, elapsed, null);
        }

        var percent = Math.Round(100.0 * (done + failed) / total, 2);
        TimeSpan? remaining = done + failed > 0 && done + failed < total
            ? TimeSpan.FromTicks((long)(elapsed.Ticks * (total - done - failed) / (double)(done + failed)))
            : TimeSpan.Zero;
        return new BulkProgress(done, failed, total, percent, elapsed, remaining);
    }
}
