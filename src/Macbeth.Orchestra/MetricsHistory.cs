using System.Diagnostics;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;

namespace Macbeth.Orchestra;

/// <summary>What the broker looks like at one moment.</summary>
public sealed record MetricsSample(
    long TimeMs,
    long Messages,
    int MqttSessions,
    long MemoryBytes,
    double CpuPercent,
    IReadOnlyDictionary<string, QueueSample> Queues,
    IReadOnlyDictionary<string, long> Lag);

public sealed record QueueSample(int Ready, int Leased, int Delayed, long Dead);

/// <summary>
/// The last hour of the broker, one sample every five seconds, in memory: what the charts of the administration pages
/// show. It starts again with the server, and each node of a cluster has its own.
/// </summary>
public sealed class MetricsHistory : IDisposable
{
    public static readonly TimeSpan Every = TimeSpan.FromSeconds(5);
    private const int Kept = 720;

    private readonly MacbethBroker _broker;
    private readonly MqttServer? _mqtt;
    private readonly Queue<MetricsSample> _samples = new();
    private readonly object _gate = new();
    private readonly Timer _timer;
    private TimeSpan _cpu;
    private long _cpuAt;
    private int _sampling;

    public MetricsHistory(MacbethBroker broker, MqttServer? mqtt = null)
    {
        _broker = broker;
        _mqtt = mqtt;
        using (var process = Process.GetCurrentProcess()) (_cpu, _cpuAt) = (process.TotalProcessorTime, Stopwatch.GetTimestamp());
        Sample();
        _timer = new Timer(_ => Sample(), null, Every, Every);
    }

    public IReadOnlyList<MetricsSample> Samples
    {
        get
        {
            lock (_gate) return [.. _samples];
        }
    }

    /// <summary>Takes a sample now. One that finds the one before still running is skipped.</summary>
    public void Sample()
    {
        if (Interlocked.Exchange(ref _sampling, 1) == 1) return;
        try
        {
            var queues = new Dictionary<string, QueueSample>(StringComparer.Ordinal);
            foreach (var name in _broker.ListQueues())
            {
                if (_broker.GetQueue(name) is not { } queue) continue;
                queue.CatchUp(); // count also what no consumer has asked for yet
                var s = queue.Stats();
                queues[name] = new QueueSample(s.Ready, s.InFlight, s.Delayed, _broker.DeadLetterCount(name));
            }

            var lag = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var name in _broker.ListStreams())
            {
                if (_broker.GetStream(name) is not { } stream) continue;
                foreach (var group in stream.ListGroups()) lag[$"{name} / {group}"] = stream.Lag(group);
            }

            using var process = Process.GetCurrentProcess();
            var (cpu, at) = (process.TotalProcessorTime, Stopwatch.GetTimestamp());
            var elapsed = Stopwatch.GetElapsedTime(_cpuAt, at).TotalMilliseconds;
            var percent = elapsed > 0 ? Math.Clamp((cpu - _cpu).TotalMilliseconds / elapsed / Environment.ProcessorCount * 100, 0, 100) : 0;
            (_cpu, _cpuAt) = (cpu, at);

            var sample = new MetricsSample(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), _broker.Log.NextOffset,
                _mqtt?.ActiveSessions ?? 0, process.WorkingSet64, Math.Round(percent, 2), queues, lag);
            lock (_gate)
            {
                _samples.Enqueue(sample);
                while (_samples.Count > Kept) _samples.Dequeue();
            }
        }
        catch (Exception ex) when (ex is ObjectDisposedException or KeyNotFoundException or InvalidOperationException
            or TimeoutException or Delivery.Replication.NotLeaderException)
        {
            // the broker is closing, a queue went while it was read, or the leader changed: the next one will do
        }
        finally
        {
            Volatile.Write(ref _sampling, 0);
        }
    }

    public void Dispose() => _timer.Dispose();
}
