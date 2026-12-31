using System.Globalization;
using System.Text;
using System.Text.Json;
using Macbeth.Core;
using Macbeth.Delivery.Replication;
using Macbeth.Storage.Log;

namespace Macbeth.Delivery;

/// <summary>Where a snapshot of the replicated state is: the header line of <c>raft/raft.snapshot</c>.</summary>
internal readonly record struct SnapshotMeta(long Index, long Term, long Main);

/// <summary>
/// Snapshots of the replicated state, so that the head of the Raft log can be dropped (see the Rust <c>snapshot</c>
/// module, which uses the same format). The message logs are only appended to, so a snapshot does not copy them: it
/// forces them to disk and remembers how long each was. <c>raft.snapshot</c> holds that and everything else, one item
/// per line: <c>T</c>, <c>E</c>, <c>S</c>, <c>G</c> partitioned topics and <c>X</c> transaction producers (the same as
/// Rust); <c>N*</c> queues, streams and exchanges (.NET only).
/// A follower that needs dropped entries says what it has of each log; the leader sends the missing records
/// (<c>M</c>, <c>P</c>, <c>N</c> and, for dead letters, <c>Q</c>, <c>D</c> lines) and then the lines above.
/// </summary>
public sealed partial class MacbethBroker
{
    private const string SnapshotFile = "raft.snapshot";
    private const int ChunkLines = 512;
    private const int ChunkCharacters = 2 * 1024 * 1024;

    private static InvalidDataException BadSnapshot(string why = "Bad snapshot.") => new(why);

    private static long Long(string text) => long.Parse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);

    private static int Int(string text) => int.Parse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);

    private static string Encode64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string Decode64(string text) => Encoding.UTF8.GetString(Convert.FromBase64String(text));

    internal static (SnapshotMeta Meta, List<string> Lines)? ReadSnapshot(string raftDirectory)
    {
        var path = Path.Combine(raftDirectory, SnapshotFile);
        if (!File.Exists(path)) return null;
        var lines = File.ReadLines(path, Encoding.UTF8).ToList();
        if (lines.Count == 0 || lines[0].Split(' ') is not ["SNAP", var index, var term, var main]) throw BadSnapshot();
        lines.RemoveAt(0);
        return (new SnapshotMeta(Long(index), Long(term), Long(main)), lines);
    }

    /// <summary>Replaces the snapshot atomically.</summary>
    internal static void WriteSnapshot(string raftDirectory, SnapshotMeta meta, IReadOnlyList<string> lines)
    {
        var path = Path.Combine(raftDirectory, SnapshotFile);
        using (var file = new FileStream(path + ".tmp", FileMode.Create, FileAccess.Write))
        {
            using var writer = new StreamWriter(file, new UTF8Encoding(false), 1 << 16, leaveOpen: true) { NewLine = "\n" };
            writer.WriteLine(string.Create(CultureInfo.InvariantCulture, $"SNAP {meta.Index} {meta.Term} {meta.Main}"));
            foreach (var line in lines) writer.WriteLine(line);
            writer.Flush();
            file.Flush(flushToDisk: true);
        }

        File.Move(path + ".tmp", path, overwrite: true);
    }

    /// <summary>
    /// The logs besides the main one and how long the snapshot says they are: <c>topic/partition</c> for partitions,
    /// <c>!queue</c> for dead letters.
    /// </summary>
    internal static SortedDictionary<string, long> LogPositions(IEnumerable<string> lines)
    {
        var positions = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var line in lines)
        {
            switch (line.Split(' '))
            {
                case ["E", var topic, var partition, var next]:
                    positions[$"{topic}/{partition}"] = Long(next);
                    break;
                case ["NL", var queue, var next]:
                    positions["!" + queue] = Long(next);
                    break;
            }
        }

        return positions;
    }

    private List<string> TopicNames() => [.. ListPartitionedTopics().Order(StringComparer.Ordinal)];

    private PartitionedTopic Topic(string name) => GetPartitionedTopic(name) ?? throw BadSnapshot();

    /// <summary>Everything that is replicated besides the records of the logs, and how long those logs are.</summary>
    internal List<string> ExportState()
    {
        var lines = new List<string> { string.Create(CultureInfo.InvariantCulture, $"H {_log.NextOffset}") };
        // Where the logs start, for those that retention has trimmed.
        lines.AddRange(LogNames().Select(name => (Name: name, Start: LogNamed(name).StartOffset)).Where(l => l.Start > 0)
            .Select(l => string.Create(CultureInfo.InvariantCulture, $"LS {l.Name} {l.Start}")));
        foreach (var name in TopicNames()) Topic(name).Export(lines);
        lock (_gate)
        {
            lines.AddRange(_transactionProducers.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => string.Create(CultureInfo.InvariantCulture, $"X {p.Key} {p.Value}")));
            if (Portable) ExportPortable(lines);
            foreach (var (name, queue) in _queues.Where(_ => !Portable).OrderBy(q => q.Key, StringComparer.Ordinal))
            {
                lines.Add($"NQ {name} {Encode64(Json(queue.Rules))} {Encode64(Json(queue.Options))}");
                lines.Add(string.Create(CultureInfo.InvariantCulture, $"NL {name} {_deadLetterLogs[name].NextOffset}"));
                var replayed = Path.Combine(_dataDirectory, "queues", name, "dlq.replay");
                if (File.Exists(replayed)) lines.Add($"NW {name} {File.ReadAllText(replayed).Trim()}");
                queue.Export(lines);
            }

            foreach (var (name, stream) in _streams.Where(_ => !Portable).OrderBy(s => s.Key, StringComparer.Ordinal))
            {
                lines.Add($"NM {name} {Encode64(Json(stream.Rules))}");
                lines.AddRange(stream.ListGroups().Order(StringComparer.Ordinal)
                    .Select(group => string.Create(CultureInfo.InvariantCulture, $"NG {name} {group} {stream.GetCommitted(group)}")));
            }

            if (!Portable)
            {
                Exchanges.Export(lines);
                lines.Add("NH"); // the retained messages follow: what a node holds of its own is replaced
                ExportRetained(lines);
            }
        }

        ExportLocks(lines);
        ExportAcl(lines);

        return lines;
    }

    /// <summary>Replaces the state (not the logs, which must already be as long as the snapshot says) with that of the lines.</summary>
    internal void LoadState(IReadOnlyList<string> lines)
    {
        foreach (var name in LogNames()) LogNamed(name).SetStart(0);
        foreach (var name in TopicNames()) Topic(name).ClearState();
        lock (_gate)
        {
            foreach (var queue in _queues.Values) queue.Dispose();
            _queues.Clear();
            _streams.Clear();
            if (PortableConfigured)
            {
                ClearPortable();
                // A portable snapshot holds all the retained messages. One of .NET says so with NH, below.
                if (!lines.Any(l => l.StartsWith('N'))) ClearRetained();
            }
            _transactionProducers.Clear();
            lock (_clusterLocks)
            {
                _clusterLocks.Clear();
                _lockCounter = 0;
            }

            Exchanges.Clear();
            var streams = Path.Combine(_dataDirectory, "streams");
            if (Directory.Exists(streams)) Directory.Delete(streams, recursive: true);
        }

        foreach (var line in lines)
        {
            var f = line.Split(' ');
            switch (f[0])
            {
                case "H":
                    // Every record may have been trimmed: nothing was sent, the numbering goes on from there.
                    if (lines.Any(l => l.StartsWith("LS - ", StringComparison.Ordinal) && Long(l[5..]) == Long(f[1]))) _log.SkipTo(Long(f[1]));
                    if (_log.NextOffset != Long(f[1])) throw BadSnapshot("The snapshot does not match the main log.");
                    break;
                case "LS":
                    break; // applied at the end
                case "NH":
                    lock (_gate) ClearRetained();
                    break;
                case "RM" when !PortableConfigured:
                    lock (_gate) ApplyShared(["retain", .. f[1..]]);
                    break;
                case "KL" or "KH" when !PortableConfigured:
                    ImportLock(f);
                    break;
                case "MB":
                    break; // the voters: the cluster node reads it
                case "AC":
                    break; // applied together, after the loop
                case "T":
                    CreateOrGrow(f[1], Int(f[2])).RestoreRoundRobin(uint.Parse(f[3], CultureInfo.InvariantCulture));
                    break;
                case "E":
                    if (lines.Contains($"LS {f[1]}/{f[2]} {f[3]}")) Topic(f[1]).Log(Int(f[2])).SkipTo(Long(f[3]));
                    if (Topic(f[1]).NextOffset(Int(f[2])) != Long(f[3])) throw BadSnapshot("The snapshot does not match the log of a partition.");
                    break;
                case "S":
                    Topic(f[1]).RestoreProducer(f[2], Long(f[3]), Int(f[4]), Long(f[5]));
                    break;
                case "G":
                    var topic = Topic(f[1]);
                    for (var p = 3; p < f.Length; p++) topic.StoreOffset(f[2], p - 3, Long(f[p]));
                    break;
                default:
                    lock (_gate)
                    {
                        // Lines of .NET alone start with N: a portable node reads them too, until its queues are converted.
                        if (PortableConfigured && f[0] != "X" && (f[0] == "RM" || !f[0].StartsWith('N'))) LoadPortableLine(f);
                        else LoadOwnLine(f);
                    }

                    break;
            }
        }

        LoadAcl(lines);

        // Last, when the logs exist and hold what the lines say.
        foreach (var line in lines)
        {
            if (line.Split(' ') is ["LS", var name, var start]) LogNamed(name).SetStart(Long(start));
        }

        lock (_gate)
        {
            SaveDefinitions();
            Exchanges.Save();
            PartitionedTopic.WriteAtomic(TransactionProducerFile, string.Concat(_transactionProducers.Select(p => $"{p.Key} {p.Value}\n")));
        }
    }

    private void LoadOwnLine(string[] f)
    {
        QueueLeaseEngine Queue() => _queues.TryGetValue(f[1], out var queue) ? queue : throw BadSnapshot();
        switch (f[0])
        {
            case "X":
                _transactionProducers[f[1]] = Long(f[2]);
                break;
            case "NQ":
                _queues[f[1]] = NewQueue(f[1], Path.Combine(_dataDirectory, "queues", f[1]),
                    JsonSerializer.Deserialize<List<RoutingRule>>(Decode64(f[2])), DeadLetterLog(f[1]),
                    JsonSerializer.Deserialize<QueueOptions>(Decode64(f[3])));
                break;
            case "NL":
                if (DeadLetterLog(f[1]).NextOffset != Long(f[2])) throw BadSnapshot("The snapshot does not match a dead-letter log.");
                break;
            case "NW":
                File.WriteAllText(Path.Combine(_dataDirectory, "queues", f[1], "dlq.replay"), f[2]);
                break;
            case "NC" or "NR" or "NP" or "NJ" or "NU" or "NF" or "NY" or "NA" or "ND" or "NK":
                Queue().Import(f);
                break;
            case "NM":
                _streams[f[1]] = new StreamEngine(f[1], _log, Path.Combine(_dataDirectory, "streams", f[1]), JsonSerializer.Deserialize<List<RoutingRule>>(Decode64(f[2]))) { Owner = this };
                break;
            case "NG":
                _streams[f[1]].Store(f[2], Long(f[3]));
                break;
            case "NX" or "NB":
                Exchanges.Import(f);
                break;
            default:
                throw BadSnapshot("The snapshot holds state of another implementation: the cluster mixes them.");
        }
    }

    private PartitionedTopic CreateOrGrow(string name, int partitions)
    {
        var topic = GetPartitionedTopic(name);
        if (topic is null) return CreatePartitionedTopicHere(name, partitions);
        if (partitions > topic.PartitionCount) topic.AddPartitionsHere(partitions);
        return topic;
    }

    private PartitionLog DeadLetterLog(string queue)
    {
        lock (_gate)
        {
            return _deadLetterLogs.TryGetValue(queue, out var log)
                ? log
                : _deadLetterLogs[queue] = new PartitionLog(Path.Combine(_dataDirectory, "queues", queue, "dlq"), _options.LogOptions);
        }
    }

    /// <summary>Forces to disk what the logs got since the given positions, so that the entries that wrote it can be dropped.</summary>
    internal void SyncLogs(long mainSince, IReadOnlyDictionary<string, long> since)
    {
        _log.SyncFrom(mainSince);
        foreach (var name in TopicNames()) Topic(name).SyncFrom(since);
        List<(string Name, PartitionLog Log)> deadLetters;
        lock (_gate) deadLetters = [.. _deadLetterLogs.Select(d => (d.Key, d.Value))];
        foreach (var (name, log) in deadLetters) log.SyncFrom(since.GetValueOrDefault("!" + name));
    }

    /// <summary>
    /// At start, before anything is opened: cuts the logs back to the snapshot and removes all the rest, which
    /// <see cref="LoadState"/> and the replicated log put back.
    /// </summary>
    private void CutBack(SnapshotMeta meta, IReadOnlyList<string> lines)
    {
        var positions = LogPositions(lines);
        void Cut(string directory, long next)
        {
            using var log = new PartitionLog(directory, _options.LogOptions);
            log.TruncateTo(next);
        }

        Cut(Path.Combine(_dataDirectory, "log"), meta.Main);
        var partitioned = Path.Combine(_dataDirectory, "partitioned");
        foreach (var topic in Directory.Exists(partitioned) ? Directory.GetDirectories(partitioned) : [])
        {
            var name = Path.GetFileName(topic)[2..];
            var count = positions.Keys.Count(k => k.StartsWith(name + "/", StringComparison.Ordinal));
            if (count == 0)
            {
                Directory.Delete(topic, recursive: true); // created after the snapshot
                continue;
            }

            File.WriteAllText(Path.Combine(topic, "partitions"), count.ToString(CultureInfo.InvariantCulture));
            foreach (var partition in Directory.GetDirectories(topic))
            {
                if (positions.TryGetValue($"{name}/{Path.GetFileName(partition)[1..]}", out var next)) Cut(partition, next);
                else Directory.Delete(partition, recursive: true);
            }

            foreach (var file in Directory.GetFiles(topic).Where(f => Path.GetFileName(f) != "partitions")) File.Delete(file);
        }

        var queues = Path.Combine(_dataDirectory, "queues");
        foreach (var queue in Directory.Exists(queues) ? Directory.GetDirectories(queues) : [])
        {
            if (!positions.TryGetValue("!" + Path.GetFileName(queue), out var next))
            {
                Directory.Delete(queue, recursive: true);
                continue;
            }

            Cut(Path.Combine(queue, "dlq"), next);
            foreach (var file in Directory.GetFiles(queue)) File.Delete(file);
        }
    }

    // ---- sending ----

    private static string RecordFields(MessageEnvelope e) =>
        string.Create(CultureInfo.InvariantCulture, $"{e.TimestampMs} {Encode64(e.Topic)} {Key(e.Key)} {Convert.ToBase64String(e.Payload.Span)}")
        + (e.Properties.IsEmpty ? string.Empty : " " + Convert.ToBase64String(e.Properties.Span)); // MQTT 5

    /// <summary>Adds records of one log from <paramref name="from"/> up to <paramref name="end"/>, as long as the chunk has room.</summary>
    private static void Fill(List<string> lines, Func<long, int, List<LogRecord>> read, long from, long end, string prefix)
    {
        var characters = 0;
        for (var next = from; next < end && lines.Count < ChunkLines && characters < ChunkCharacters;)
        {
            var records = read(next, (int)Math.Min(end - next, 64));
            if (records.Count == 0 || records[0].Offset != next) throw BadSnapshot("A record of the snapshot is gone.");
            foreach (var record in records)
            {
                if (record.Offset >= end || lines.Count >= ChunkLines || characters >= ChunkCharacters) break;
                var line = string.Create(CultureInfo.InvariantCulture, $"{prefix} {record.Offset} {RecordFields(record.Envelope)}");
                characters += line.Length;
                lines.Add(line);
                next = record.Offset + 1;
            }
        }
    }

    /// <summary>The next chunk for a follower that has <paramref name="have"/>: (state lines before it, last chunk, lines).</summary>
    internal (long At, bool Done, List<string> Lines) Chunk(SnapshotMeta meta, IReadOnlyList<string> snapshot, string have)
    {
        var lines = new List<string>();
        if (have.Length == 0) return (0, false, lines); // first ask what it has
        var held = have.Split(';').Select(item => item.Split('=')).Where(p => p.Length == 2)
            .ToDictionary(p => p[0], p => Long(p[1]), StringComparer.Ordinal);
        // Where a log started when the snapshot was taken: nothing before that is sent, the follower skips there.
        var starts = snapshot.Select(l => l.Split(' ')).Where(f => f is ["LS", _, _]).ToDictionary(f => f[1], f => Long(f[2]), StringComparer.Ordinal);
        long From(string name, long from, string jump)
        {
            var start = starts.GetValueOrDefault(name);
            if (from >= start) return from;
            lines.Add(string.Create(CultureInfo.InvariantCulture, $"J {jump} {start}"));
            return start;
        }

        var main = held.GetValueOrDefault("M");
        if (main < meta.Main)
        {
            Fill(lines, _log.ReadStored, From(MainLog, main, MainLog), meta.Main, "M");
            return (0, false, lines);
        }

        foreach (var (name, end) in LogPositions(snapshot))
        {
            var from = held.GetValueOrDefault(name);
            if (from >= end) continue;
            if (name[0] == '!')
            {
                var queue = name[1..];
                lines.Add($"Q {queue}");
                Fill(lines, DeadLetterLog(queue).Read, from, end, $"D {queue}");
            }
            else
            {
                var (topic, partition) = (name[..name.IndexOf('/')], Int(name[(name.IndexOf('/') + 1)..]));
                var owner = Topic(topic);
                lines.Add(string.Create(CultureInfo.InvariantCulture, $"P {topic} {snapshot.Count(l => l.StartsWith($"E {topic} ", StringComparison.Ordinal))}"));
                Fill(lines, owner.Log(partition).ReadStored, From(name, from, name), end, string.Create(CultureInfo.InvariantCulture, $"N {topic} {partition}"));
            }

            return (0, false, lines);
        }

        var taken = held.TryGetValue("I", out var index) && index == meta.Index ? held.GetValueOrDefault("K") : 0;
        var start = (int)Math.Min(taken, snapshot.Count);
        var characters = 0;
        for (var i = start; i < snapshot.Count && lines.Count < ChunkLines && (characters < ChunkCharacters || lines.Count == 0); i++)
        {
            characters += snapshot[i].Length;
            lines.Add(snapshot[i]);
        }

        return (start, start + lines.Count == snapshot.Count, lines);
    }

    // ---- receiving ----

    /// <summary>A snapshot a follower is taking in. Records go straight into the logs; <see cref="Abort"/> cuts them off again.</summary>
    internal sealed class SnapshotInstall
    {
        private readonly MacbethBroker _broker;
        private readonly long _mainBefore;
        private readonly Dictionary<string, long[]> _topicsBefore = new(StringComparer.Ordinal);
        private readonly Dictionary<string, long> _deadLettersBefore;
        private long _index;

        public SnapshotInstall(MacbethBroker broker, long index)
        {
            _broker = broker;
            _index = index;
            _mainBefore = broker.Log.NextOffset;
            foreach (var name in broker.TopicNames())
            {
                var topic = broker.Topic(name);
                _topicsBefore[name] = [.. Enumerable.Range(0, topic.PartitionCount).Select(topic.NextOffset)];
            }

            lock (broker._gate) _deadLettersBefore = broker._deadLetterLogs.ToDictionary(d => d.Key, d => d.Value.NextOffset, StringComparer.Ordinal);
        }

        /// <summary>State lines received.</summary>
        public List<string> Lines { get; } = [];

        /// <summary>Takes a chunk and returns the messages of the main log that are new here.</summary>
        public List<MessageEnvelope> Take(long index, long at, IReadOnlyList<string> lines)
        {
            var added = new List<MessageEnvelope>();
            if (index != _index)
            {
                _index = index;
                Lines.Clear(); // a newer snapshot: its state from the start, the records stay
            }

            static MessageEnvelope Envelope(string[] f, int i) =>
                new(Decode64(f[i + 1]), Convert.FromBase64String(f[i + 3]), Long(f[i]), f[i + 2] == "-" ? null : Decode64(f[i + 2][1..]))
                {
                    Properties = f.Length > i + 4 ? Convert.FromBase64String(f[i + 4]) : default(ReadOnlyMemory<byte>),
                };

            // Appends at the offset the leader has it: nothing when it is here already.
            static bool Append(PartitionLog log, long offset, MessageEnvelope envelope)
            {
                if (offset < log.NextOffset) return false;
                log.AppendBuffered(envelope);
                return true;
            }

            foreach (var line in lines)
            {
                var f = line.Split(' ');
                // A record that does not follow what is here: the leader thinks this node has more than it does.
                // The answer will correct it.
                if (f[0] == "M" && Long(f[1]) > _broker.Log.NextOffset) return added;
                if (f[0] == "D" && Long(f[2]) > _broker.DeadLetterLog(f[1]).NextOffset) return added;
                if (f[0] == "N" && Long(f[3]) > _broker.Topic(f[1]).NextOffset(Int(f[2]))) return added;
                switch (f[0])
                {
                    case "J":
                        _broker.LogNamed(f[1]).SkipTo(Long(f[2]));
                        break;
                    case "M":
                        var envelope = Envelope(f, 2);
                        if (Append(_broker.Log, Long(f[1]), envelope)) added.Add(envelope);
                        break;
                    case "P":
                        _broker.CreateOrGrow(f[1], Int(f[2]));
                        break;
                    case "N":
                        _broker.Topic(f[1]).AppendReplica(Int(f[2]), Long(f[3]), Envelope(f, 4));
                        break;
                    case "Q":
                        _broker.DeadLetterLog(f[1]);
                        break;
                    case "D":
                        Append(_broker.DeadLetterLog(f[1]), Long(f[2]), Envelope(f, 3));
                        break;
                    default:
                        // The state lines of a chunk come together; a chunk sent twice is taken once.
                        if (at == Lines.Count) Lines.AddRange(lines);
                        return added;
                }
            }

            return added;
        }

        /// <summary>
        /// True when the last chunk has come and the logs are as long as the state says. When they are not (the leader
        /// was wrong about what this node had), the state lines are dropped and asked for again after the records.
        /// </summary>
        public bool Complete(bool done, long at, int count)
        {
            if (!done || Lines.Count != at + count) return false;
            var main = Lines.FirstOrDefault(l => l.StartsWith("H ", StringComparison.Ordinal))?[2..];
            var whole = main is not null && (Long(main) == _broker.Log.NextOffset || Lines.Contains("LS - " + main));
            foreach (var (name, next) in LogPositions(Lines))
            {
                long have;
                if (name[0] == '!')
                {
                    lock (_broker._gate) have = _broker._deadLetterLogs.TryGetValue(name[1..], out var log) ? log.NextOffset : 0;
                }
                else
                {
                    var (topic, partition) = (_broker.GetPartitionedTopic(name[..name.IndexOf('/')]), Int(name[(name.IndexOf('/') + 1)..]));
                    have = topic is not null && partition < topic.PartitionCount ? topic.NextOffset(partition) : 0;
                    if (Lines.Contains(string.Create(CultureInfo.InvariantCulture, $"LS {name} {next}"))) continue;
                }

                whole &= have == next;
            }

            if (!whole) Lines.Clear();
            return whole;
        }

        /// <summary>What this node has now, for the leader.</summary>
        public string Have()
        {
            var have = new StringBuilder().Append(CultureInfo.InvariantCulture, $"I={_index};M={_broker.Log.NextOffset}");
            foreach (var name in _broker.TopicNames())
            {
                var topic = _broker.Topic(name);
                for (var p = 0; p < topic.PartitionCount; p++) have.Append(CultureInfo.InvariantCulture, $";{name}/{p}={topic.NextOffset(p)}");
            }

            lock (_broker._gate)
            {
                foreach (var (name, log) in _broker._deadLetterLogs) have.Append(CultureInfo.InvariantCulture, $";!{name}={log.NextOffset}");
            }

            return have.Append(CultureInfo.InvariantCulture, $";K={Lines.Count}").ToString();
        }

        /// <summary>Cuts off what was received: entries of the replicated log are about to be applied again.</summary>
        public void Abort()
        {
            _broker.Log.TruncateTo(_mainBefore);
            foreach (var name in _broker.TopicNames())
            {
                if (_topicsBefore.TryGetValue(name, out var offsets))
                {
                    var topic = _broker.Topic(name);
                    // A partition added by the snapshot starts empty again.
                    for (var p = 0; p < topic.PartitionCount; p++) topic.TruncateTo(p, p < offsets.Length ? offsets[p] : 0);
                }
                else
                {
                    lock (_broker._gate)
                    {
                        _broker._partitioned.Remove(name, out var open);
                        open?.Dispose();
                        Directory.Delete(_broker.PartitionedDirectory(name), recursive: true);
                    }
                }
            }

            lock (_broker._gate)
            {
                foreach (var (name, log) in _broker._deadLetterLogs.ToList())
                {
                    if (_deadLettersBefore.TryGetValue(name, out var next))
                    {
                        log.TruncateTo(next);
                        continue;
                    }

                    log.Dispose();
                    _broker._deadLetterLogs.Remove(name);
                    Directory.Delete(Path.Combine(_broker._dataDirectory, "queues", name), recursive: true);
                }
            }
        }
    }
}
