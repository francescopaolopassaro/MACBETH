using System.Globalization;
using Macbeth.Delivery.Replication;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>
/// Retention by age and size of the main log and of the partitions. It moves the logical start of each log
/// (<see cref="PartitionLog.StartOffset"/>); queues forget the messages before it. In a cluster the leader decides where
/// the logs start and replicates that (<c>LT</c>, the same as Rust), so that every node holds the same records; the files
/// go when a snapshot has been saved. Dead-letter logs are kept whole.
/// </summary>
public sealed partial class MacbethBroker
{
    private const string MainLog = "-";

    private PartitionLog LogNamed(string name)
    {
        if (name == MainLog) return _log;
        var slash = name.IndexOf('/');
        return (GetPartitionedTopic(name[..slash]) ?? throw new KeyNotFoundException($"Partitioned topic '{name[..slash]}' does not exist."))
            .Log(int.Parse(name[(slash + 1)..], CultureInfo.InvariantCulture));
    }

    private List<string> LogNames()
    {
        List<string> names = [MainLog];
        foreach (var topic in ListPartitionedTopics().Order(StringComparer.Ordinal))
        {
            var count = GetPartitionedTopic(topic)?.PartitionCount ?? 0;
            names.AddRange(Enumerable.Range(0, count).Select(p => string.Create(CultureInfo.InvariantCulture, $"{topic}/{p}")));
        }

        return names;
    }

    /// <summary>
    /// Applies the retention of the options now (the server does it from time to time). Returns the number of segments
    /// removed; in a cluster, the number of logs trimmed (only the leader trims, the other nodes get 0).
    /// Without a cluster the main log is also compacted by key, unless
    /// <see cref="BrokerOptions.CompactWithRetention"/> is false.
    /// </summary>
    public int ApplyRetention()
    {
        var cluster = Cluster;
        var inGroups = cluster?.RetainPartitions() ?? 0;
        if (cluster is null && _options.CompactWithRetention)
        {
            lock (_gate)
            {
                ThrowIfDisposed();
                _log.Compact(NeededByQueues());
            }
        }
        else if (cluster is not null && cluster.Role != RaftRole.Leader)
        {
            return inGroups;
        }

        var now = Replicating.Now;
        long? maxBytes = _options.RetentionMaxBytes > 0 ? _options.RetentionMaxBytes : null;
        var trims = new List<(string Name, long Start)>();
        foreach (var name in LogNames())
        {
            var log = LogNamed(name);
            var start = log.RetentionStart(now, _options.RetentionMaxAge, maxBytes);
            if (start > log.StartOffset) trims.Add((name, start));
        }

        if (trims.Count == 0)
        {
            return inGroups;
        }

        if (cluster is not null)
        {
            try
            {
                return inGroups + (int)cluster.Execute("LT " + string.Join(' ', trims.Select(t => string.Create(CultureInfo.InvariantCulture, $"{t.Name} {t.Start}"))))!;
            }
            catch (NotLeaderException)
            {
                return inGroups;
            }
        }

        Trim(trims);
        return trims.Sum(t => LogNamed(t.Name).Reclaim());
    }

    /// <summary>
    /// Removes, once and now, what is past the given size or age from the main log and from each partition, as the
    /// <c>RETAIN</c> command does. Returns the number of segments removed. Not in a cluster.
    /// </summary>
    public int Retain(long? maxBytes, TimeSpan? maxAge)
    {
        if (Cluster is not null) throw new NotSupportedException("Not available in a cluster: retention comes from the settings.");
        var trims = new List<(string Name, long Start)>();
        foreach (var name in LogNames())
        {
            var log = LogNamed(name);
            var start = log.RetentionStart(Replicating.Now, maxAge, maxBytes);
            if (start > log.StartOffset) trims.Add((name, start));
        }

        Trim(trims);
        return trims.Sum(t => LogNamed(t.Name).Reclaim());
    }

    /// <summary>Keeps only the latest record of each key in the main log. Returns its size before and after. Not in a cluster.</summary>
    public (long Before, long After) CompactLog()
    {
        if (Cluster is not null) throw new NotSupportedException("Compaction is off in cluster mode.");
        lock (_gate)
        {
            ThrowIfDisposed();
            var before = _log.TotalBytes;
            _log.Compact(NeededByQueues());
            return (before, _log.TotalBytes);
        }
    }

    /// <summary>The first offset of the main log that a queue may still deliver: compaction keeps from there on.</summary>
    private long NeededByQueues() => _queues.Values.Select(q => q.LowestNeeded()).DefaultIfEmpty(long.MaxValue).Min();

    /// <summary>Moves the start of the logs forward, on this node.</summary>
    private int Trim(IReadOnlyList<(string Name, long Start)> trims)
    {
        foreach (var (name, start) in trims)
        {
            var log = LogNamed(name);
            if (start <= log.StartOffset) continue;
            log.SetStart(start);
            if (name != MainLog) continue;
            lock (_gate)
            {
                foreach (var queue in _queues.Values) queue.Expire(start);
            }
        }

        return trims.Count;
    }

    private int ApplyTrim(string[] f)
    {
        var trims = new List<(string, long)>();
        for (var i = 1; i + 1 < f.Length; i += 2) trims.Add((f[i], long.Parse(f[i + 1], CultureInfo.InvariantCulture)));
        return Trim(trims);
    }

    /// <summary>Deletes the segments before the start of each log. In a cluster: only once a snapshot holds those starts.</summary>
    internal void Reclaim()
    {
        foreach (var name in LogNames()) LogNamed(name).Reclaim();
    }
}
