using Macbeth.Delivery.Replication;

namespace Macbeth.Delivery.Tests;

/// <summary>The same scenarios as the tests of the Rust <c>raft</c> module.</summary>
public sealed class RaftTests
{
    /// <summary>A cluster in a simulated network that loses, delays and reorders messages, with partitions and crashes.</summary>
    private sealed class Sim
    {
        private readonly string[] _ids;
        private readonly Random _random;
        private readonly List<(long Due, int From, int To, RaftMessage Message)> _network = [];
        private readonly Dictionary<long, string> _leaders = [];
        private readonly int _seed;
        private long _now;

        private readonly int _voters;

        public int Changes { get; private set; }

        private static string? LastConfig(IEnumerable<RaftEntry> entries) => entries.Select(e => e.Data).LastOrDefault(d => d.StartsWith("CF ", StringComparison.Ordinal));

        public Sim(int size, int seed, int? voters = null)
        {
            _voters = voters ?? size; // the first this many are voters at the start; the others may be added
            _seed = seed;
            _random = new Random(seed);
            _ids = [.. Enumerable.Range(0, size).Select(i => "n" + i)];
            Nodes = new RaftNode?[size];
            Disks = [.. Enumerable.Range(0, size).Select(_ => new MemoryRaftStorage())];
            Applied = [.. Enumerable.Range(0, size).Select(_ => new List<RaftEntry>())];
            Cut = new bool[size];
            for (var i = 0; i < size; i++) Start(i);
        }

        public RaftNode?[] Nodes { get; }

        public MemoryRaftStorage[] Disks { get; }

        public List<RaftEntry>[] Applied { get; }

        /// <summary>What each node saved as its snapshot, and the chunks it is taking in.</summary>
        private readonly Dictionary<int, List<RaftEntry>> _saved = [];
        private readonly Dictionary<int, List<RaftEntry>> _staged = [];

        public int Installs { get; private set; }

        /// <summary>Chance in 100, at each step and node, of saving a snapshot and dropping the log before it.</summary>
        public int Compaction { get; set; }

        private List<RaftEntry> Saved(int i) => _saved.TryGetValue(i, out var s) ? s : _saved[i] = [];

        private List<RaftEntry> Staged(int i) => _staged.TryGetValue(i, out var s) ? s : _staged[i] = [];

        /// <summary>Every entry any node has applied, by position: no node may ever disagree with it.</summary>
        public List<RaftEntry> Committed { get; } = [];

        public bool[] Cut { get; }

        public void Start(int i)
        {
            Nodes[i] = new RaftNode(_ids[i], _ids.Take(_voters).Where(id => id != _ids[i]), Disks[i], _now, seed: _random.Next());
            if (i >= _voters) Nodes[i]!.Join();
            Nodes[i]!.SetBaseConfig(LastConfig(Saved(i)));
            Applied[i].Clear();
            Applied[i].AddRange(Saved(i));
            Staged(i).Clear();
            Nodes[i]!.RestoreApplied(Saved(i).Count);
        }

        public void Crash(int i) => Nodes[i] = null;

        public void Post(int from, List<(string To, RaftMessage Message)> messages, int loss)
        {
            foreach (var (to, sent) in messages)
            {
                var message = sent;
                // The owner fills a snapshot chunk: here the state is the list of applied entries, sent 3 at a time.
                if (message is SnapshotChunk chunk)
                {
                    var state = Saved(from);
                    var parts = chunk.Have.Split(':');
                    var start = parts.Length == 2 && int.Parse(parts[0]) == state.Count ? Math.Min(int.Parse(parts[1]), state.Count) : 0;
                    var lines = state.Skip(start).Take(3).Select(e => $"{e.Term} {e.Data}").ToList();
                    message = chunk with
                    {
                        Index = state.Count, LastTerm = state.Count == 0 ? 0 : state[^1].Term, At = start, Lines = lines,
                        Done = start + lines.Count == state.Count, Have = string.Empty,
                    };
                }

                if (_random.Next(100) >= loss) _network.Add((_now + 1 + _random.Next(40), from, Array.IndexOf(_ids, to), message));
            }
        }

        /// <summary>Asks whoever leads to hand over to the node.</summary>
        public void HandOver(int to, int loss)
        {
            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is { } node) Post(i, node.TransferLeadership(_ids[to]), loss);
            }
        }

        public void Step(int loss)
        {
            _now += 10;
            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is { } node) Post(i, node.Tick(_now), loss);
            }

            var due = _network.Where(m => m.Due <= _now).OrderBy(m => m.Due).ToList();
            _network.RemoveAll(m => m.Due <= _now);
            foreach (var (_, from, to, message) in due)
            {
                if (Cut[from] == Cut[to] && Nodes[to] is { } node)
                {
                    if (message is Append) Staged(to).Clear();
                    var replies = node.Receive(_ids[from], message, _now);
                    if (node.TakeChunk() is var (leader, chunk))
                    {
                        var staged = Staged(to);
                        if (chunk.At == staged.Count)
                        {
                            staged.AddRange(chunk.Lines.Select(l => l.Split(' ', 2)).Select(p => new RaftEntry(long.Parse(p[0]), p[1])));
                        }

                        if (chunk.Done && staged.Count == chunk.Index)
                        {
                            Applied[to].Clear();
                            Applied[to].AddRange(staged);
                            _saved[to] = [.. staged];
                            staged.Clear();
                            Installs++;
                            node.SetBaseConfig(LastConfig(_saved[to]));
                            replies.AddRange(node.Installed(leader, chunk));
                        }
                        else
                        {
                            replies.AddRange(node.ChunkTaken(leader, chunk, $"{chunk.Index}:{staged.Count}"));
                        }
                    }

                    Post(to, replies, loss);
                }
            }

            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is not { } node) continue;
                if (node.Role == RaftRole.Leader)
                {
                    _leaders.TryAdd(node.Term, node.Id);
                    Assert.True(_leaders[node.Term] == node.Id, $"seed {_seed}: two leaders in term {node.Term}");
                }

                foreach (var (index, entry) in node.TakeCommitted())
                {
                    Assert.Equal(Applied[i].Count + 1, index);
                    if (index <= Committed.Count) Assert.True(Committed[(int)index - 1] == entry, $"seed {_seed}: node {i} disagrees on committed entry {index}");
                    else Committed.Add(entry);
                    Applied[i].Add(entry);
                }

                Assert.True(Committed.Take(Applied[i].Count).SequenceEqual(Applied[i]), $"seed {_seed}: node {i} holds another state");
                if (Compaction > 0 && _random.Next(100) < Compaction && Applied[i].Count > Saved(i).Count)
                {
                    _saved[i] = [.. Applied[i]];
                    Disks[i].Compact(Math.Max(0, Applied[i].Count - 2));
                    node.SetBaseConfig(LastConfig(_saved[i]));
                }
            }
        }

        /// <summary>Asks the leader to add the node (filling it first) or, when it is a voter, to remove it.</summary>
        public void Change(int target, int loss)
        {
            var name = _ids[target];
            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is not { Role: RaftRole.Leader } node) continue;
                var members = node.Members.ToList();
                var messages = new List<(string To, RaftMessage Message)>();
                if (members.Contains(name))
                {
                    if (members.Count <= 2) continue;
                    members.Remove(name);
                }
                else
                {
                    messages = node.AddLearner(name);
                    if ((node.Matched(name) ?? 0) < node.CommitIndex)
                    {
                        Post(i, messages, loss);
                        continue;
                    }

                    members.Add(name);
                }

                if (node.ProposeConfig("CF " + string.Join(',', members), out var more) is not null) Changes++;
                messages.AddRange(more);
                Post(i, messages, loss);
            }
        }

        public void Propose(string data, int loss)
        {
            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is { Role: RaftRole.Leader } node && node.Propose(data, out var messages) is not null) Post(i, messages, loss);
            }
        }

        public void StartCrashed()
        {
            for (var i = 0; i < Nodes.Length; i++)
            {
                if (Nodes[i] is null) Start(i);
            }
        }
    }

    [Fact]
    public void Committed_entries_survive_losses_partitions_and_crashes()
    {
        var total = 0;
        for (var seed = 1; seed <= 150; seed++)
        {
            var size = seed % 3 == 0 ? 5 : 3;
            var sim = new Sim(size, seed);
            var faults = new Random(seed * 7919);
            for (var step = 0; step < 1500; step++)
            {
                if (step % 100 == 0)
                {
                    var which = faults.Next(size);
                    switch (faults.Next(5))
                    {
                        case 0: sim.Cut[which] = true; break;
                        case 1: sim.Crash(which); break;
                        case 2: Array.Clear(sim.Cut); break;
                        case 3: sim.StartCrashed(); break;
                    }
                }

                if (step % 7 == 0) sim.Propose("m" + step, 10);
                sim.Step(10);
            }

            // Healed, the cluster converges and keeps working.
            Array.Clear(sim.Cut);
            sim.StartCrashed();
            for (var i = 0; i < 600; i++) sim.Step(0);
            sim.Propose("last", 0);
            for (var i = 0; i < 100; i++) sim.Step(0);
            Assert.True(sim.Committed[^1].Data == "last", $"seed {seed}: the cluster did not recover");
            Assert.All(sim.Applied, applied => Assert.Equal(sim.Committed, applied));
            total += sim.Committed.Count;
        }

        Assert.True(total > 150 * 60, $"the runs must commit a fair amount, committed {total}");
    }

    [Fact]
    public void With_compaction_lagging_and_restarted_nodes_get_the_state_from_a_snapshot()
    {
        var installs = 0;
        for (var seed = 1; seed <= 150; seed++)
        {
            var size = seed % 3 == 0 ? 5 : 3;
            var sim = new Sim(size, seed) { Compaction = 3 };
            var faults = new Random(seed * 7919);
            for (var step = 0; step < 1500; step++)
            {
                if (step % 100 == 0)
                {
                    var which = faults.Next(size);
                    switch (faults.Next(5))
                    {
                        case 0: sim.Cut[which] = true; break;
                        case 1: sim.Crash(which); break;
                        case 2: Array.Clear(sim.Cut); break;
                        case 3: sim.StartCrashed(); break;
                    }
                }

                if (step % 7 == 0) sim.Propose("m" + step, 10);
                sim.Step(10);
            }

            Array.Clear(sim.Cut);
            sim.StartCrashed();
            for (var i = 0; i < 600; i++) sim.Step(0);
            sim.Propose("last", 0);
            for (var i = 0; i < 100; i++) sim.Step(0);
            Assert.True(sim.Committed[^1].Data == "last", $"seed {seed}: the cluster did not recover");
            Assert.All(sim.Applied, applied => Assert.Equal(sim.Committed, applied));
            installs += sim.Installs;
        }

        Assert.True(installs > 50, $"snapshots must really be used, installed {installs}");
    }

    [Fact]
    public void A_file_log_can_drop_its_head_and_be_reopened()
    {
        var directory = Path.Combine(Path.GetTempPath(), "macbeth-raft", Guid.NewGuid().ToString("N"));
        try
        {
            using (var log = new FileRaftStorage(directory))
            {
                log.Append([new(1, "a"), new(1, "b"), new(2, "c"), new(2, "d")]);
                log.Compact(2);
                Assert.Equal((2L, 4L, 1L, 2L), (log.BaseIndex, log.LastIndex, log.TermAt(2), log.TermAt(3)));
                log.Append([new(3, "e")]);
                Assert.Equal([new(2, "c"), new(2, "d"), new(3, "e")], log.Entries(3, 10));
                log.TruncateFrom(5);
            }

            using (var log = new FileRaftStorage(directory))
            {
                Assert.Equal((2L, 4L, 1L), (log.BaseIndex, log.LastIndex, log.TermAt(2)));
                Assert.Equal([new(2, "d")], log.Entries(4, 10));
                log.Reset(10, 4);
                Assert.Equal((10L, 10L, 4L), (log.BaseIndex, log.LastIndex, log.TermAt(10)));
                log.Append([new(4, "f")]);
            }

            using var again = new FileRaftStorage(directory);
            Assert.Equal((10L, 11L), (again.BaseIndex, again.LastIndex));
            Assert.Equal([new(4, "f")], again.Entries(11, 10));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public void A_leader_cut_from_the_majority_steps_down_and_commits_nothing()
    {
        var sim = new Sim(3, 7);
        for (var i = 0; i < 300; i++) sim.Step(0);
        var old = Array.FindIndex(sim.Nodes, n => n!.Role == RaftRole.Leader);
        sim.Cut[old] = true;
        var before = sim.Committed.Count;
        Assert.NotNull(sim.Nodes[old]!.Propose("lost", out var messages));
        sim.Post(old, messages, 0);
        for (var i = 0; i < 300; i++) sim.Step(0);
        Assert.NotEqual(RaftRole.Leader, sim.Nodes[old]!.Role);
        Assert.True(sim.Committed.Count > before, "the majority elected a new leader");
        sim.Cut[old] = false;
        for (var i = 0; i < 300; i++) sim.Step(0);
        Assert.DoesNotContain(sim.Committed, e => e.Data == "lost");
        Assert.Equal(sim.Committed, sim.Applied[old]);
    }

    [Fact]
    public void The_file_storage_keeps_state_and_entries_and_drops_a_torn_line()
    {
        var directory = Path.Combine(Path.GetTempPath(), "macbeth-raft", Guid.NewGuid().ToString("N"));
        try
        {
            using (var storage = new FileRaftStorage(directory))
            {
                storage.SetState(3, "n1");
                storage.Append([new(1, "a b"), new(2, ""), new(3, "c")]);
                storage.TruncateFrom(3);
                storage.Append([new(3, "d")]);
            }

            File.AppendAllText(Path.Combine(directory, "raft.log"), "3 torn");
            using var again = new FileRaftStorage(directory);
            Assert.Equal((3L, "n1", 3L), (again.Term, again.VotedFor, again.LastIndex));
            Assert.Equal([new(1, "a b"), new(2, ""), new(3, "d")], again.Entries(1, 10));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public void A_cut_off_node_does_not_raise_its_term_or_depose_the_leader_when_it_returns()
    {
        var sim = new Sim(3, 11);
        for (var i = 0; i < 300; i++) sim.Step(0);
        var leader = Array.FindIndex(sim.Nodes, n => n!.Role == RaftRole.Leader);
        var term = sim.Nodes[leader]!.Term;
        var lost = (leader + 1) % 3;
        sim.Cut[lost] = true;
        for (var i = 0; i < 600; i++) sim.Step(0);
        Assert.Equal(term, sim.Nodes[lost]!.Term); // no election without a majority to vote
        sim.Cut[lost] = false;
        for (var i = 0; i < 300; i++) sim.Step(0);
        Assert.Equal((RaftRole.Leader, term), (sim.Nodes[leader]!.Role, sim.Nodes[leader]!.Term));
    }

    [Fact]
    public void A_node_that_lost_its_disk_is_filled_again()
    {
        var sim = new Sim(3, 9);
        for (var i = 0; i < 300; i++) sim.Step(0);
        for (var i = 0; i < 20; i++)
        {
            sim.Propose("w" + i, 0);
            sim.Step(0);
        }

        for (var i = 0; i < 100; i++) sim.Step(0);
        var leader = Array.FindIndex(sim.Nodes, n => n!.Role == RaftRole.Leader);
        var wiped = (leader + 1) % 3;
        sim.Crash(wiped);
        sim.Disks[wiped] = new MemoryRaftStorage();
        sim.Start(wiped);
        for (var i = 0; i < 600; i++) sim.Step(0);
        Assert.Equal(sim.Committed, sim.Applied[wiped]);
    }

    [Fact]
    public void Leadership_is_handed_to_the_node_asked_for()
    {
        for (var seed = 1; seed <= 50; seed++)
        {
            var sim = new Sim(3, seed);
            for (var i = 0; i < 300; i++) sim.Step(0);
            var old = Array.FindIndex(sim.Nodes, n => n!.Role == RaftRole.Leader);
            var target = (old + 1) % 3;
            sim.Propose("a", 0);
            for (var i = 0; i < 30; i++) sim.Step(0);
            sim.HandOver(target, 0);
            // Well before any election timeout.
            for (var i = 0; i < 30; i++) sim.Step(0);
            Assert.True(sim.Nodes[target]!.Role == RaftRole.Leader, $"seed {seed}");
        }
    }

    [Fact]
    public void Voters_are_added_and_removed_one_at_a_time_through_faults()
    {
        var (changes, installs) = (0, 0);
        for (var seed = 1; seed <= 150; seed++)
        {
            var sim = new Sim(6, seed, voters: 3) { Compaction = seed % 2 == 0 ? 3 : 0 };
            var faults = new Random(seed * 7919);
            var target = 3;
            for (var step = 0; step < 2500; step++)
            {
                if (step % 100 == 0)
                {
                    var which = faults.Next(6);
                    switch (faults.Next(6))
                    {
                        case 0: sim.Cut[which] = true; break;
                        case 1: sim.Crash(which); break;
                        case 2: Array.Clear(sim.Cut); break;
                        case 3 or 4: sim.StartCrashed(); break;
                    }
                }

                if (step % 150 == 0) target = faults.Next(6);
                if (step % 25 == 0)
                {
                    sim.Change(target, 10);
                    if (step % 150 == 100) target = faults.Next(6);
                }

                if (step % 7 == 0) sim.Propose("m" + step, 10);
                if (step % 170 == 3) sim.HandOver(faults.Next(6), 10);
                sim.Step(10);
            }

            Array.Clear(sim.Cut);
            sim.StartCrashed();
            for (var i = 0; i < 800; i++) sim.Step(0);
            sim.Propose("last", 0);
            for (var i = 0; i < 300; i++) sim.Step(0);
            Assert.True(sim.Committed[^1].Data == "last", $"seed {seed}: the cluster did not recover");
            var members = sim.Nodes.First(n => n?.Role == RaftRole.Leader)!.Members;
            foreach (var member in members) Assert.Equal(sim.Committed, sim.Applied[int.Parse(member[1..])]);
            changes += sim.Changes;
            installs += sim.Installs;
        }

        Assert.True(changes > 600 && installs > 50, $"the runs must change membership and use snapshots: {changes} {installs}");
    }

    [Fact]
    public void A_batch_is_committed_in_order()
    {
        var sim = new Sim(3, 5);
        for (var i = 0; i < 300; i++) sim.Step(0);
        var leader = Array.FindIndex(sim.Nodes, n => n!.Role == RaftRole.Leader);
        var names = Enumerable.Range(0, 1500).Select(i => "b" + i).ToList();
        Assert.NotNull(sim.Nodes[leader]!.ProposeBatch(names, out var messages));
        sim.Post(leader, messages, 0);
        for (var i = 0; i < 300; i++) sim.Step(0);
        Assert.Equal(names, sim.Committed.Select(e => e.Data).Where(d => d.Length > 0));
    }
}
