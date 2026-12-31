using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Macbeth.Core;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>The member is unknown or its generation is old: join again and use the new assignment.</summary>
public class GroupRebalanceException(string message = "The group was rebalanced: join again.") : InvalidOperationException(message);

/// <summary>The partition is not assigned to the member.</summary>
public sealed class PartitionNotAssignedException() : GroupRebalanceException("The partition is not assigned to this member.");

/// <summary>Where a message was stored. <paramref name="Offset"/> is -1 when an older producer sequence was repeated.</summary>
public sealed record PublishedMessage(int Partition, long Offset, bool Duplicate);

public sealed record GroupAssignment(long Generation, IReadOnlyList<int> Partitions);

public sealed record PartitionMessage(int Partition, LogRecord Record);

/// <summary>
/// A topic split into partitions, with consumer groups. Same rules as the Rust <c>partitioned</c> module:
/// a key always goes to the same partition (FNV-1a 32 of its UTF-8 bytes); the members of a group share the
/// partitions evenly, keep what they had when the group changes (sticky), and every change raises the generation, so
/// that a member with an old assignment cannot commit; partitions can be added, never removed; a producer that sends sequence numbers can retry without creating duplicates.
/// </summary>
public sealed partial class PartitionedTopic : IDisposable
{
    public const int MaxPartitions = 256;
    public const int MaxMembers = 1024;
    public const int MaxGroups = 1024;
    public const int MaxProducers = 10_000;
    public static readonly TimeSpan DefaultSessionTimeout = TimeSpan.FromSeconds(30);

    private readonly object _gate = new();
    private readonly string _directory;
    private PartitionLog[] _partitions;
    private readonly PartitionLogOptions? _options;
    private readonly Dictionary<string, Group> _groups = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Last> _producers = new(StringComparer.Ordinal);
    private readonly Func<long> _clockMs;
    private FileStream _journal;
    private int _journalLines;
    private uint _roundRobin;

    private sealed class Member
    {
        public long LastSeenMs;
        public long TimeoutMs;
    }

    private sealed class Group(int partitions)
    {
        public long Generation;
        public readonly SortedDictionary<string, Member> Members = new(StringComparer.Ordinal);
        public long[] Offsets = new long[partitions];
        public string[] Owners = []; // member that holds each partition, as of generation AssignedAt
        public long AssignedAt = -1;
    }

    private readonly record struct Last(long Sequence, int Partition, long Offset);

    private PartitionedTopic(string directory, PartitionLogOptions? options, Func<long>? clockMs)
    {
        _directory = directory;
        _options = options;
        _clockMs = clockMs ?? (() => Environment.TickCount64);
        var count = ReadPartitionCount(directory);
        _partitions = Enumerable.Range(0, count)
            .Select(p => new PartitionLog(Path.Combine(directory, "p" + p.ToString(CultureInfo.InvariantCulture)), options))
            .ToArray();
        LoadGroups();
        _journal = LoadProducers();
    }

    /// <summary>Creates the topic, or opens it when it exists with the same partition count.</summary>
    public static PartitionedTopic Create(string directory, int partitions, PartitionLogOptions? options = null, Func<long>? clockMs = null)
    {
        if (partitions is < 1 or > MaxPartitions)
        {
            throw new ArgumentOutOfRangeException(nameof(partitions), "A topic has 1 to 256 partitions.");
        }

        Directory.CreateDirectory(directory);
        var meta = Path.Combine(directory, "partitions");
        if (!File.Exists(meta))
        {
            WriteAtomic(meta, partitions.ToString(CultureInfo.InvariantCulture));
        }
        else if (ReadPartitionCount(directory) != partitions)
        {
            throw new ArgumentException("The topic exists with a different number of partitions.", nameof(partitions));
        }

        return new PartitionedTopic(directory, options, clockMs);
    }

    public static PartitionedTopic Open(string directory, PartitionLogOptions? options = null, Func<long>? clockMs = null) =>
        new(directory, options, clockMs);

    /// <summary>The broker that owns the topic: in a cluster, changes go through its replicated log.</summary>
    internal MacbethBroker? Owner { get; set; }

    internal PartitionedTopic OwnedBy(MacbethBroker owner)
    {
        Owner = owner;
        return this;
    }

    private string Name => Path.GetFileName(_directory)[2..];

    /// <summary>Group membership is the leader's alone.</summary>
    private void RequireLeader() => Owner?.Cluster?.RequireLeader();

    /// <summary>Set when the records are not here but in the partition groups of the cluster.</summary>
    private Replication.ClusterNode? Groups => Owner?.Cluster is { PartitionGroups: > 0 } cluster ? cluster : null;

    private IReadOnlyList<LogRecord> Records(int partition, long fromOffset, int maxCount)
    {
        var log = Partition(partition);
        return Groups is { } groups ? groups.Shard(Name, partition)?.Read(partition, fromOffset, maxCount) ?? [] : log.Read(fromOffset, maxCount);
    }

    private (long Start, long End) Bounds(int partition)
    {
        var log = Partition(partition);
        if (Groups is not { } groups) return (log.StartOffset, log.NextOffset);
        if (groups.Shard(Name, partition) is not { } shard) return (0, 0);
        lock (shard._gate) return (shard._partitions[partition].StartOffset, shard._partitions[partition].NextOffset);
    }

    public int PartitionCount => _partitions.Length;

    /// <summary>Lower-case letters, digits, '-', '_', '.', 1 to 64, starting and ending with a letter or digit.
    /// Lower case only, because names become file names and Windows does not tell case apart.</summary>
    public static bool IsValidName(string? name) => name is not null && NamePattern().IsMatch(name);

    /// <summary>FNV-1a, 32 bit.</summary>
    public static uint KeyHash(string key)
    {
        var hash = 0x811c9dc5u;
        foreach (var b in Encoding.UTF8.GetBytes(key))
        {
            hash = unchecked((hash ^ b) * 0x01000193u);
        }

        return hash;
    }

    public int PartitionOf(string key) => (int)(KeyHash(key) % (uint)_partitions.Length);

    public long NextOffset(int partition)
    {
        lock (_gate)
        {
            return Bounds(partition).End;
        }
    }

    /// <summary>Appends a message. A producer id with a sequence makes a retry safe.</summary>
    public PublishedMessage Publish(MessageEnvelope envelope, string? producerId = null, long sequence = 0)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (Owner?.Replicator is not null)
        {
            if (producerId is not null)
            {
                RequireName(producerId, nameof(producerId));
                ArgumentOutOfRangeException.ThrowIfNegative(sequence);
            }

            return Groups is { } groups
                ? groups.PublishPartitioned(Name, _partitions.Length, envelope, producerId, sequence)
                : Owner.ReplicatePublish(Name, envelope, producerId, sequence);
        }

        return Store(null, envelope, producerId, sequence);
    }

    /// <summary>Appends to a partition chosen by whoever proposed the command, on this node only.</summary>
    internal PublishedMessage PublishTo(int partition, MessageEnvelope envelope, string? producerId, long sequence)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(partition, _partitions.Length);
        return Store(partition, envelope, producerId, sequence);
    }

    private PublishedMessage Store(int? chosen, MessageEnvelope envelope, string? producerId, long sequence)
    {

        lock (_gate)
        {
            if (producerId is not null)
            {
                RequireName(producerId, nameof(producerId));
                ArgumentOutOfRangeException.ThrowIfNegative(sequence);
                if (_producers.TryGetValue(producerId, out var last))
                {
                    if (sequence <= last.Sequence)
                    {
                        return new PublishedMessage(last.Partition, sequence == last.Sequence ? last.Offset : -1, true);
                    }
                }
                else if (_producers.Count >= MaxProducers)
                {
                    throw new ArgumentException("Too many producers.", nameof(producerId));
                }
            }

            var partition = chosen ?? PartitionFor(envelope);
            var offset = _partitions[partition].NextOffset;
            if (producerId is not null)
            {
                Note($"S {producerId} {sequence} {partition} {offset}\n");
            }

            try
            {
                _partitions[partition].Append(envelope);
            }
            catch when (producerId is not null)
            {
                Note($"C {producerId}\n");
                throw;
            }

            if (producerId is not null)
            {
                _producers[producerId] = new Last(sequence, partition, offset);
                CompactJournal();
            }

            return new PublishedMessage(partition, offset, false);
        }
    }

    public IReadOnlyList<LogRecord> Read(int partition, long fromOffset, int maxCount)
    {
        lock (_gate)
        {
            return Records(partition, fromOffset, maxCount);
        }
    }

    /// <summary>Adds a member (or refreshes it) and returns its assignment.</summary>
    public GroupAssignment Join(string group, string member, TimeSpan? sessionTimeout = null)
    {
        RequireName(group, nameof(group));
        RequireName(member, nameof(member));
        var timeout = sessionTimeout ?? DefaultSessionTimeout;
        ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.FromMilliseconds(1), nameof(sessionTimeout));
        RequireLeader();
        lock (_gate)
        {
            if (!_groups.TryGetValue(group, out var state))
            {
                if (_groups.Count >= MaxGroups)
                {
                    throw new ArgumentException("Too many groups.", nameof(group));
                }

                _groups[group] = state = new Group(_partitions.Length);
            }

            Expire(state);
            if (!state.Members.TryGetValue(member, out var entry))
            {
                if (state.Members.Count >= MaxMembers)
                {
                    throw new ArgumentException("Too many members.", nameof(member));
                }

                state.Members[member] = entry = new Member();
                state.Generation++;
            }

            entry.LastSeenMs = _clockMs();
            entry.TimeoutMs = (long)timeout.TotalMilliseconds;
            return Assignment(state, member);
        }
    }

    /// <summary>Keeps the member alive. A changed generation means a rebalance happened.</summary>
    public GroupAssignment Heartbeat(string group, string member)
    {
        RequireLeader();
        lock (_gate)
        {
            return Assignment(Alive(group, member), member);
        }
    }

    public void Leave(string group, string member)
    {
        RequireLeader();
        lock (_gate)
        {
            if (_groups.TryGetValue(group, out var state) && state.Members.Remove(member))
            {
                state.Generation++;
            }
        }
    }

    /// <summary>Records of the member's partitions from the committed offsets, at most <paramref name="max"/> in all.</summary>
    public IReadOnlyList<PartitionMessage> Poll(string group, string member, long generation, int max)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(max);
        RequireLeader();
        lock (_gate)
        {
            var state = Alive(group, member);
            if (state.Generation != generation)
            {
                throw new GroupRebalanceException();
            }

            var assigned = Assignment(state, member).Partitions;
            var result = new List<PartitionMessage>();
            for (var i = 0; i < assigned.Count; i++)
            {
                var left = assigned.Count - i;
                var share = (max - result.Count + left - 1) / left;
                if (share <= 0)
                {
                    continue;
                }

                var partition = assigned[i];
                result.AddRange(Records(partition, state.Offsets[partition], share).Select(r => new PartitionMessage(partition, r)));
            }

            return result;
        }
    }

    /// <summary>Persists <paramref name="nextOffset"/> as the group's next offset in the partition.</summary>
    public void Commit(string group, string member, long generation, int partition, long nextOffset)
    {
        if (Owner?.Replicator is not null)
        {
            Owner.Cluster!.RequireLeader();
            Check(group, member, generation, partition, nextOffset);
            Owner.ReplicateOffset(Name, group, partition, nextOffset);
            return;
        }

        lock (_gate)
        {
            CheckCommit(group, member, generation, partition, nextOffset);
            StoreOffset(group, partition, nextOffset);
        }
    }

    internal void Check(string group, string member, long generation, int partition, long nextOffset)
    {
        lock (_gate)
        {
            CheckCommit(group, member, generation, partition, nextOffset);
        }
    }

    /// <summary>Held by a transaction while it applies, so that readers see all of it or none.</summary>
    internal object Gate => _gate;

    internal PartitionLog Log(int partition) => Partition(partition);

    internal int PartitionFor(MessageEnvelope envelope) =>
        envelope.Key is null ? (int)(_roundRobin++ % (uint)_partitions.Length) : PartitionOf(envelope.Key);

    internal void CheckCommit(string group, string member, long generation, int partition, long nextOffset)
    {
        var end = Bounds(partition).End;
        var state = Alive(group, member);
        if (state.Generation != generation)
        {
            throw new GroupRebalanceException();
        }

        if (!Assignment(state, member).Partitions.Contains(partition))
        {
            throw new PartitionNotAssignedException();
        }

        if (nextOffset < 0 || nextOffset > end)
        {
            throw new ArgumentOutOfRangeException(nameof(nextOffset), "The offset is out of range.");
        }
    }

    internal void StoreOffset(string group, int partition, long nextOffset)
    {
        if (!_groups.TryGetValue(group, out var state))
        {
            _groups[group] = state = new Group(_partitions.Length); // recovery, before any member has joined
        }

        var offsets = (long[])state.Offsets.Clone();
        offsets[partition] = nextOffset;
        WriteAtomic(Path.Combine(_directory, $"g-{group}.offsets"), string.Join(' ', offsets.Select(o => o.ToString(CultureInfo.InvariantCulture))));
        state.Offsets = offsets;
    }

    /// <summary>The groups that have joined or committed.</summary>
    public IReadOnlyList<string> ListGroups()
    {
        lock (_gate) return [.. _groups.Keys.Order(StringComparer.Ordinal)];
    }

    /// <summary>Bytes on disk of the records of every partition.</summary>
    public long TotalBytes
    {
        get
        {
            lock (_gate) return _partitions.Sum(p => p.TotalBytes);
        }
    }

    /// <summary>Records not yet committed by the group, over all partitions.</summary>
    public long Lag(string group)
    {
        lock (_gate)
        {
            _groups.TryGetValue(group, out var state);
            return Enumerable.Range(0, _partitions.Length).Sum(p =>
            {
                var (start, end) = Bounds(p);
                return Math.Max(0, end - Math.Max(state?.Offsets[p] ?? 0, start));
            });
        }
    }

    /// <summary>Applies size retention to every partition.</summary>
    public int ApplyRetention(long maxBytesPerPartition)
    {
        if (Owner?.Cluster is not null)
        {
            return 0; // in a cluster the broker trims all nodes together (MacbethBroker.ApplyRetention)
        }

        lock (_gate)
        {
            return _partitions.Sum(p => p.ApplyRetention(maxBytesPerPartition));
        }
    }

    /// <summary>Keeps only the latest record of every key, in each partition.</summary>
    public void Compact()
    {
        if (Owner?.Cluster is not null)
        {
            throw new NotSupportedException("Compaction is off in cluster mode.");
        }

        lock (_gate)
        {
            foreach (var partition in _partitions)
            {
                partition.Compact();
            }
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _journal.Dispose();
            foreach (var partition in _partitions)
            {
                partition.Dispose();
            }
        }
    }

    private PartitionLog Partition(int partition)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(partition, _partitions.Length);
        return _partitions[partition];
    }

    private static void RequireName(string name, string parameter)
    {
        if (!IsValidName(name))
        {
            throw new ArgumentException("Names are 1-64 lower-case letters, digits, '-', '_' or '.', starting and ending with a letter or digit.", parameter);
        }
    }

    private void Expire(Group group)
    {
        var now = _clockMs();
        var expired = group.Members.Where(m => now - m.Value.LastSeenMs > m.Value.TimeoutMs).Select(m => m.Key).ToList();
        foreach (var member in expired)
        {
            group.Members.Remove(member);
        }

        if (expired.Count > 0)
        {
            group.Generation++;
        }
    }

    /// <summary>The group, after expiry, with the member marked alive.</summary>
    private Group Alive(string group, string member)
    {
        if (!_groups.TryGetValue(group, out var state))
        {
            throw new GroupRebalanceException();
        }

        Expire(state);
        if (!state.Members.TryGetValue(member, out var entry))
        {
            throw new GroupRebalanceException();
        }

        entry.LastSeenMs = _clockMs();
        return state;
    }

    private GroupAssignment Assignment(Group group, string member)
    {
        Rebalance(group);
        var partitions = Enumerable.Range(0, _partitions.Length).Where(p => group.Owners[p] == member).ToArray();
        return new GroupAssignment(group.Generation, partitions);
    }

    /// <summary>Recomputes who holds what after a change: members keep their partitions up to an even share.</summary>
    private void Rebalance(Group group)
    {
        if (group.AssignedAt == group.Generation && group.Owners.Length == _partitions.Length) return;
        group.AssignedAt = group.Generation;
        Array.Resize(ref group.Owners, _partitions.Length);
        if (group.Members.Count == 0)
        {
            Array.Clear(group.Owners);
            return;
        }

        var share = _partitions.Length / group.Members.Count;
        var larger = _partitions.Length % group.Members.Count;
        var held = new SortedDictionary<string, int>(group.Members.Keys.ToDictionary(m => m, _ => 0), StringComparer.Ordinal);
        var free = new List<int>();
        for (var p = 0; p < _partitions.Length; p++)
        {
            if (group.Owners[p] is { } owner && held.TryGetValue(owner, out var n) && (n < share || (n == share && larger > 0)))
            {
                if (n == share) larger--;
                held[owner] = n + 1;
            }
            else
            {
                free.Add(p);
            }
        }

        // Those with least come first; `larger` of them end with one more.
        foreach (var p in free)
        {
            var member = held.MinBy(h => h.Value).Key;
            held[member]++;
            group.Owners[p] = member;
        }
    }

    /// <summary>Adds partitions, up to <paramref name="count"/> in all. Members must join again; keys may map elsewhere.</summary>
    public void AddPartitions(int count)
    {
        if (Owner?.Replicator is not null)
        {
            Owner.ReplicateGrow(Name, count);
            return;
        }

        AddPartitionsHere(count);
    }

    /// <summary>Adds the partitions on this node only.</summary>
    internal void AddPartitionsHere(int count)
    {
        lock (_gate)
        {
            if (count < _partitions.Length || count > MaxPartitions)
            {
                throw new ArgumentOutOfRangeException(nameof(count), "The number of partitions can only grow, up to 256.");
            }

            if (count == _partitions.Length) return;
            var added = Enumerable.Range(_partitions.Length, count - _partitions.Length)
                .Select(p => new PartitionLog(Path.Combine(_directory, "p" + p.ToString(CultureInfo.InvariantCulture)), _options))
                .ToArray();
            WriteAtomic(Path.Combine(_directory, "partitions"), count.ToString(CultureInfo.InvariantCulture));
            _partitions = [.. _partitions, .. added];
            foreach (var group in _groups.Values)
            {
                Array.Resize(ref group.Offsets, count);
                group.Generation++;
            }
        }
    }

    /// <summary>True when the member would get records, or must learn of a change, by polling now.</summary>
    private bool HasRecords(string group, string member, long generation)
    {
        lock (_gate)
        {
            if (!_groups.TryGetValue(group, out var state) || state.Generation != generation || !state.Members.ContainsKey(member)) return true;
            return Assignment(state, member).Partitions.Any(p => Bounds(p).End > state.Offsets[p]);
        }
    }

    /// <summary>Like <see cref="Poll"/>, but waits up to <paramref name="wait"/> for something to read (long polling).</summary>
    public async Task<IReadOnlyList<PartitionMessage>> PollAsync(string group, string member, long generation, int max, TimeSpan wait, CancellationToken ct = default)
    {
        var until = Environment.TickCount64 + (long)wait.TotalMilliseconds;
        while (Environment.TickCount64 < until && !HasRecords(group, member, generation))
        {
            await Task.Delay(10, ct).ConfigureAwait(false);
        }

        return Poll(group, member, generation, max);
    }

    private static int ReadPartitionCount(string directory)
    {
        var text = File.ReadAllText(Path.Combine(directory, "partitions")).Trim();
        return int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var count) && count is >= 1 and <= MaxPartitions
            ? count
            : throw new InvalidDataException("Bad partition count.");
    }

    internal static void WriteAtomic(string path, string text)
    {
        var temporary = path + ".tmp";
        using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write))
        {
            file.Write(Encoding.UTF8.GetBytes(text));
            file.Flush(flushToDisk: true);
        }

        File.Move(temporary, path, overwrite: true);
    }

    // ---- snapshots of a replica ----

    internal void Export(List<string> lines)
    {
        lock (_gate)
        {
            lines.Add(string.Create(CultureInfo.InvariantCulture, $"T {Name} {_partitions.Length} {_roundRobin}"));
            for (var p = 0; p < _partitions.Length; p++) lines.Add(string.Create(CultureInfo.InvariantCulture, $"E {Name} {p} {_partitions[p].NextOffset}"));
            lines.AddRange(_producers.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p =>
                string.Create(CultureInfo.InvariantCulture, $"S {Name} {p.Key} {p.Value.Sequence} {p.Value.Partition} {p.Value.Offset}")));
            lines.AddRange(_groups.OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => $"G {Name} {g.Key} {string.Join(' ', g.Value.Offsets)}"));
        }
    }

    /// <summary>Forgets producers and groups, before those of a snapshot are put back.</summary>
    internal void ClearState()
    {
        lock (_gate)
        {
            foreach (var name in _groups.Keys) File.Delete(Path.Combine(_directory, $"g-{name}.offsets"));
            _groups.Clear();
            _producers.Clear();
            _journal.Dispose();
            _journal = RewriteJournal(Path.Combine(_directory, "producers.journal"));
        }
    }

    internal void RestoreRoundRobin(uint value)
    {
        lock (_gate) _roundRobin = value;
    }

    internal void RestoreProducer(string id, long sequence, int partition, long offset)
    {
        lock (_gate)
        {
            Note(string.Create(CultureInfo.InvariantCulture, $"S {id} {sequence} {partition} {offset}\n"));
            _producers[id] = new Last(sequence, partition, offset);
        }
    }

    internal void TruncateTo(int partition, long offset)
    {
        lock (_gate) _partitions[partition].TruncateTo(offset);
    }

    internal void SyncFrom(IReadOnlyDictionary<string, long> since)
    {
        lock (_gate)
        {
            for (var p = 0; p < _partitions.Length; p++) _partitions[p].SyncFrom(since.GetValueOrDefault(string.Create(CultureInfo.InvariantCulture, $"{Name}/{p}")));
        }
    }

    /// <summary>Appends a record that another replica stored at <paramref name="offset"/>: nothing when it is here already.</summary>
    internal void AppendReplica(int partition, long offset, MessageEnvelope envelope)
    {
        lock (_gate)
        {
            var log = _partitions[partition];
            if (offset < log.NextOffset) return;
            if (offset > log.NextOffset) throw new InvalidDataException("Records are missing before this one.");
            log.AppendBuffered(envelope);
        }
    }

    private void LoadGroups()
    {
        foreach (var path in Directory.EnumerateFiles(_directory, "g-*.offsets"))
        {
            var group = new Group(_partitions.Length);
            var fields = File.ReadAllText(path).Split(' ', StringSplitOptions.RemoveEmptyEntries);
            for (var p = 0; p < fields.Length && p < group.Offsets.Length; p++)
            {
                _ = long.TryParse(fields[p], NumberStyles.None, CultureInfo.InvariantCulture, out group.Offsets[p]);
            }

            _groups[Path.GetFileName(path)[2..^".offsets".Length]] = group;
        }
    }

    /// <summary>Each line is written before its record. It counts only if the record really reached the partition.</summary>
    private FileStream LoadProducers()
    {
        var path = Path.Combine(_directory, "producers.journal");
        var text = File.Exists(path) ? File.ReadAllText(path) : string.Empty;
        var previous = new Dictionary<string, Last?>(StringComparer.Ordinal);
        // The piece after the last newline is a line cut by a crash.
        foreach (var line in text.Split('\n').SkipLast(1))
        {
            var fields = line.Split(' ');
            if (fields is ["S", var producer, var sequenceText, var partitionText, var offsetText]
                && long.TryParse(sequenceText, out var sequence) && int.TryParse(partitionText, out var partition) && long.TryParse(offsetText, out var offset))
            {
                if (partition >= 0 && partition < _partitions.Length && _partitions[partition].NextOffset > offset)
                {
                    previous[producer] = _producers.TryGetValue(producer, out var old) ? old : null;
                    _producers[producer] = new Last(sequence, partition, offset);
                }
            }
            else if (fields is ["C", var cancelled] && previous.Remove(cancelled, out var before))
            {
                if (before is { } last)
                {
                    _producers[cancelled] = last;
                }
                else
                {
                    _producers.Remove(cancelled);
                }
            }
        }

        return RewriteJournal(path);
    }

    private FileStream RewriteJournal(string path)
    {
        WriteAtomic(path, string.Concat(_producers.Select(p => $"S {p.Key} {p.Value.Sequence} {p.Value.Partition} {p.Value.Offset}\n")));
        _journalLines = _producers.Count;
        return new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.Read);
    }

    private void Note(string line)
    {
        _journal.Write(Encoding.UTF8.GetBytes(line));
        _journal.Flush(flushToDisk: true);
        _journalLines++;
    }

    private void CompactJournal()
    {
        // The default log options flush every append, so the records named by the lines are already on disk.
        if (_journalLines <= 1000 + (4 * _producers.Count))
        {
            return;
        }

        _journal.Dispose();
        _journal = RewriteJournal(Path.Combine(_directory, "producers.journal"));
    }

    [GeneratedRegex(@"^[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?\z")]
    private static partial Regex NamePattern();
}
