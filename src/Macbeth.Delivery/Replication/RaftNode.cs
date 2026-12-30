using System.Globalization;
using System.Text;

namespace Macbeth.Delivery.Replication;

/// <summary>A message between two nodes. See <see cref="RaftWire"/> for the format on the wire.</summary>
public abstract record RaftMessage(long Term);

/// <summary>With <paramref name="Pre"/>, only asks whether the vote for the term would be given: nothing changes.</summary>
public sealed record RequestVote(long Term, long LastIndex, long LastTerm, bool Pre = false) : RaftMessage(Term);

public sealed record Vote(long Term, bool Granted, bool Pre = false) : RaftMessage(Term);

public sealed record Append(long Term, long PrevIndex, long PrevTerm, long Commit, IReadOnlyList<RaftEntry> Entries) : RaftMessage(Term);

/// <summary>On success <paramref name="Index"/> is the last entry now matching the leader; on failure the follower's last index.</summary>
public sealed record Appended(long Term, bool Success, long Index) : RaftMessage(Term);

/// <summary>
/// A chunk of the state up to <paramref name="Index"/>. <paramref name="At"/> numbers the state lines before these;
/// <paramref name="Done"/> marks the last chunk. As it leaves the node, <paramref name="Have"/> holds what the
/// follower said it has (it is not sent); the owner fills the rest.
/// </summary>
public sealed record SnapshotChunk(long Term, long Index, long LastTerm, long At, bool Done, IReadOnlyList<string> Lines, string Have = "")
    : RaftMessage(Term);

/// <summary>What the follower has so far: the next chunk starts from there.</summary>
public sealed record Snapshotted(long Term, long Index, string Have) : RaftMessage(Term);

/// <summary>The leader of the term hands over: the node starts an election at once.</summary>
public sealed record TimeoutNow(long Term) : RaftMessage(Term);

/// <summary>A vote request of a node the leader handed over to: given although a leader was just heard.</summary>
public sealed record TransferVote(long Term, long LastIndex, long LastTerm) : RaftMessage(Term);

public enum RaftRole
{
    Follower,
    Candidate,
    Leader,
}

public sealed record RaftTiming(long ElectionMinMs = 600, long ElectionMaxMs = 1200, long HeartbeatMs = 100);

/// <summary>
/// Raft leader election and log replication, without I/O besides <see cref="IRaftStorage"/>: time and incoming
/// messages are passed in, messages to send come out. Same rules as the Rust <c>raft</c> module. Not thread safe.
/// A node asks for a pre-vote before it starts an election, so one that was cut off does not disturb the others.
/// The owner may drop the head of the log once it has saved its state; a follower that needs dropped entries gets that
/// state instead, in chunks, whose content is the owner's business.
/// Not implemented: membership changes (the node list is fixed).
/// </summary>
public sealed class RaftNode
{
    /// <summary>Most entries sent in one message.</summary>
    public const int Batch = 512;

    /// <summary>Data of one message, beyond the first entry.</summary>
    private const int BatchCharacters = 4 * 1024 * 1024;

    private sealed class Peer
    {
        public long Next;
        public long Matched;
        public bool Waiting; // entries are on their way: more go with the reply, or again at the next heartbeat
        public long HeardMs;
        public string Have = string.Empty; // what the follower last said it has of the snapshot
    }

    private string[] _peers;
    private IReadOnlyList<string> _initial = [];
    private string? _baseConfig;
    private readonly List<(long Index, string Data)> _configs = [];
    private readonly List<string> _learners = [];
    private readonly IRaftStorage _storage;
    private readonly RaftTiming _timing;
    private readonly HashSet<string> _votes = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Peer> _followers = new(StringComparer.Ordinal);
    private readonly Random _random;
    private long _applied;
    private (string From, SnapshotChunk Chunk)? _chunk;
    private bool _preVoting; // the votes being collected are pre-votes for the next term
    private long _electionAt;
    private long _heartbeatAt;
    private long? _leaderHeardMs;
    private List<(string To, RaftMessage Message)> _out = [];

    public RaftNode(string id, IEnumerable<string> peers, IRaftStorage storage, long nowMs, RaftTiming? timing = null, int? seed = null)
    {
        Id = id;
        _peers = [.. peers];
        _storage = storage;
        _timing = timing ?? new RaftTiming();
        _random = seed is { } s ? new Random(s) : new Random();
        ResetElection(nowMs);
        CommitIndex = _applied = storage.BaseIndex; // what was dropped from the log had been applied
        _initial = [.. _peers.Append(Id).Order(StringComparer.Ordinal)];
        ScanConfigs();
    }

    public long AppliedIndex => _applied;

    /// <summary>After a restart: the state up to <paramref name="index"/> was loaded from a snapshot.</summary>
    public void RestoreApplied(long index)
    {
        _applied = Math.Max(_applied, index);
        CommitIndex = Math.Max(CommitIndex, index);
    }

    /// <summary>The chunk received by the last <see cref="Receive"/>, if any. Answer with <see cref="ChunkTaken"/> or <see cref="Installed"/>.</summary>
    public (string From, SnapshotChunk Chunk)? TakeChunk()
    {
        var chunk = _chunk;
        _chunk = null;
        return chunk;
    }

    public List<(string To, RaftMessage Message)> ChunkTaken(string from, SnapshotChunk chunk, string have) =>
        [(from, new Snapshotted(_storage.Term, chunk.Index, have))];

    /// <summary>The owner has taken the whole state up to the chunk's index and saved it.</summary>
    public List<(string To, RaftMessage Message)> Installed(string from, SnapshotChunk chunk)
    {
        if (_storage.LastIndex >= chunk.Index && _storage.TermAt(chunk.Index) == chunk.LastTerm)
        {
            _storage.Compact(chunk.Index);
            _configs.RemoveAll(c => c.Index <= chunk.Index);
        }
        else
        {
            _storage.Reset(chunk.Index, chunk.LastTerm);
            _configs.Clear();
        }

        Refresh();
        RestoreApplied(chunk.Index);
        return [(from, new Appended(_storage.Term, true, chunk.Index))];
    }

    public string Id { get; }

    public RaftRole Role { get; private set; }

    public long Term => _storage.Term;

    /// <summary>The leader of the current term, when known.</summary>
    public string? Leader { get; private set; }

    public long CommitIndex { get; private set; }

    private int Majority => (Members.Count / 2) + 1;

    private bool IsMember => _peers.Length < Members.Count;

    /// <summary>Itself, when it has a vote, and the voters among the followers for which <paramref name="test"/> holds.</summary>
    private int VotersWhere(Func<Peer, bool> test) =>
        (IsMember ? 1 : 0) + _peers.Count(p => _followers.TryGetValue(p, out var peer) && test(peer));

    /// <summary>The voters an entry names: <c>CF node,node,... [node=address ...]</c>. Null for any other entry.</summary>
    public static IReadOnlyList<string>? ConfigMembers(string data) =>
        data.StartsWith("CF ", StringComparison.Ordinal)
            ? [.. data.Split(' ')[1].Split(',', StringSplitOptions.RemoveEmptyEntries).Order(StringComparer.Ordinal)]
            : null;

    /// <summary>The voters now, sorted.</summary>
    public IReadOnlyList<string> Members => Config is { } config ? ConfigMembers(config)! : _initial;

    /// <summary>The configuration entry in force, when the voters are no longer those of the start.</summary>
    public string? Config => ConfigAt(long.MaxValue);

    public string? ConfigAt(long index)
    {
        for (var i = _configs.Count - 1; i >= 0; i--)
        {
            if (_configs[i].Index <= index) return _configs[i].Data;
        }

        return _baseConfig;
    }

    /// <summary>The owner loaded a snapshot, or saved one: this was the configuration there.</summary>
    public void SetBaseConfig(string? data)
    {
        _baseConfig = data;
        Refresh();
    }

    /// <summary>This node is being added to a running cluster: it has no vote until an entry of the log gives it one.</summary>
    public void Join()
    {
        _initial = [.. _initial.Where(m => m != Id)];
        Refresh();
    }

    private void ScanConfigs()
    {
        var from = _storage.BaseIndex + 1;
        for (var entries = _storage.Entries(from, 1024); entries.Count > 0; entries = _storage.Entries(from, 1024))
        {
            for (var i = 0; i < entries.Count; i++)
            {
                if (entries[i].Data.StartsWith("CF ", StringComparison.Ordinal)) _configs.Add((from + i, entries[i].Data));
            }

            from += entries.Count;
        }

        Refresh();
    }

    /// <summary>Brings the peers, and on a leader its followers, in line with the configuration.</summary>
    private void Refresh()
    {
        _peers = [.. Members.Where(m => m != Id)];
        _learners.RemoveAll(l => _peers.Contains(l, StringComparer.Ordinal));
        if (Role != RaftRole.Leader) return;
        var next = _storage.LastIndex + 1;
        var heard = _followers.Count == 0 ? 0 : _followers.Values.Max(p => p.HeardMs);
        var wanted = _peers.Concat(_learners).ToList();
        foreach (var gone in _followers.Keys.Except(wanted, StringComparer.Ordinal).ToList()) _followers.Remove(gone);
        foreach (var added in wanted.Where(w => !_followers.ContainsKey(w))) _followers[added] = new Peer { Next = next, HeardMs = heard };
    }

    /// <summary>Leader: starts filling a node that is not a voter yet.</summary>
    public List<(string To, RaftMessage Message)> AddLearner(string id)
    {
        if (Role == RaftRole.Leader && id != Id && !_peers.Contains(id, StringComparer.Ordinal))
        {
            if (!_learners.Contains(id, StringComparer.Ordinal))
            {
                _learners.Add(id);
                Refresh();
            }

            SendTo(id);
        }

        return Drain();
    }

    public void RemoveLearner(string id)
    {
        _learners.Remove(id);
        Refresh();
    }

    /// <summary>Leader: how far a voter or learner has the log.</summary>
    public long? Matched(string id) => _followers.TryGetValue(id, out var peer) ? peer.Matched : null;

    /// <summary>
    /// Changes the voters: <paramref name="data"/> is a configuration entry that adds or removes one node. Returns its
    /// index, or null when this node is not the leader or an earlier change is not committed yet.
    /// </summary>
    public long? ProposeConfig(string data, out List<(string To, RaftMessage Message)> messages)
    {
        messages = [];
        if (Role != RaftRole.Leader || ConfigMembers(data) is not { Count: > 0 } wanted) return null;
        var old = Members;
        var changed = wanted.Except(old, StringComparer.Ordinal).Count() + old.Except(wanted, StringComparer.Ordinal).Count();
        var settled = (_configs.Count == 0 || _configs[^1].Index <= CommitIndex) && _storage.TermAt(CommitIndex) == _storage.Term;
        return changed == 1 && settled ? ProposeBatch([data], out messages)?.Index : null;
    }

    /// <summary>Leader: hands over to a voter that has the whole log. Nothing happens otherwise.</summary>
    public List<(string To, RaftMessage Message)> TransferLeadership(string id) =>
        Role == RaftRole.Leader && _peers.Contains(id, StringComparer.Ordinal) && Matched(id) == _storage.LastIndex
            ? [(id, new TimeoutNow(_storage.Term))]
            : [];

    /// <summary>A vote of a term at least as new as this node's: given to the first candidate whose log is not behind.</summary>
    private void CastVote(string from, long term, long lastIndex, long lastTerm, long nowMs)
    {
        if (term > _storage.Term) StepDown(term);
        var mine = (_storage.TermAt(_storage.LastIndex), _storage.LastIndex);
        var granted = term == _storage.Term
            && (_storage.VotedFor is null || _storage.VotedFor == from)
            && (lastTerm, lastIndex).CompareTo(mine) >= 0;
        if (granted)
        {
            _storage.SetState(term, from);
            ResetElection(nowMs);
        }

        _out.Add((from, new Vote(_storage.Term, granted)));
    }

    private void AppendEntries(IReadOnlyList<RaftEntry> entries)
    {
        var first = _storage.LastIndex + 1;
        _storage.Append(entries);
        var before = _configs.Count;
        for (var i = 0; i < entries.Count; i++)
        {
            if (entries[i].Data.StartsWith("CF ", StringComparison.Ordinal)) _configs.Add((first + i, entries[i].Data));
        }

        if (_configs.Count != before) Refresh();
    }

    private void ResetElection(long nowMs) =>
        _electionAt = nowMs + _random.NextInt64(_timing.ElectionMinMs, _timing.ElectionMaxMs + 1);

    private void StepDown(long term)
    {
        if (term > _storage.Term)
        {
            _storage.SetState(term, null);
            Leader = null;
        }

        Role = RaftRole.Follower;
    }

    private List<(string To, RaftMessage Message)> Drain()
    {
        var result = _out;
        _out = [];
        return result;
    }

    /// <summary>Call often (more often than the heartbeat interval).</summary>
    public List<(string To, RaftMessage Message)> Tick(long nowMs)
    {
        if (Role == RaftRole.Leader)
        {
            // A leader that no longer reaches a majority stops acting as one.
            if (VotersWhere(p => nowMs - p.HeardMs < _timing.ElectionMaxMs) < Majority)
            {
                Role = RaftRole.Follower;
                Leader = null;
                ResetElection(nowMs);
            }
            else if (nowMs >= _heartbeatAt)
            {
                _heartbeatAt = nowMs + _timing.HeartbeatMs;
                foreach (var peer in _followers.Values) peer.Waiting = false;
                Replicate();
            }
        }
        else if (nowMs >= _electionAt && IsMember)
        {
            Role = RaftRole.Candidate;
            Leader = null;
            _preVoting = true;
            _votes.Clear();
            _votes.Add(Id);
            ResetElection(nowMs);
            if (_votes.Count >= Majority) Elect(nowMs);
            else Ask(_storage.Term + 1, pre: true);
        }

        return Drain();
    }

    private void Ask(long term, bool pre)
    {
        var request = new RequestVote(term, _storage.LastIndex, _storage.TermAt(_storage.LastIndex), pre);
        _out.AddRange(_peers.Select(p => (p, (RaftMessage)request)));
    }

    /// <summary>A majority would vote: start the real election.</summary>
    private void Elect(long nowMs)
    {
        var term = _storage.Term + 1;
        _storage.SetState(term, Id);
        _preVoting = false;
        _votes.Clear();
        _votes.Add(Id);
        ResetElection(nowMs);
        if (_votes.Count >= Majority) Lead(nowMs);
        else Ask(term, pre: false);
    }

    private void Lead(long nowMs)
    {
        Role = RaftRole.Leader;
        Leader = Id;
        var next = _storage.LastIndex + 1;
        _followers.Clear();
        _learners.Clear();
        foreach (var peer in _peers) _followers[peer] = new Peer { Next = next, HeardMs = nowMs };
        _heartbeatAt = nowMs + _timing.HeartbeatMs;
        // Entries of earlier terms are committed only together with one of this term.
        _storage.Append([new RaftEntry(_storage.Term, string.Empty)]);
        AdvanceCommit();
        Replicate();
    }

    private void Replicate()
    {
        foreach (var peer in _peers.Concat(_learners).ToList()) SendTo(peer);
    }

    private void SendTo(string id)
    {
        if (!_followers.TryGetValue(id, out var peer) || peer.Waiting) return;
        var previous = peer.Next - 1;
        if (previous < _storage.BaseIndex)
        {
            // Those entries are gone: the follower gets the state instead.
            peer.Waiting = true;
            _out.Add((id, new SnapshotChunk(_storage.Term, 0, 0, 0, false, [], peer.Have)));
            return;
        }

        var entries = _storage.Entries(peer.Next, Batch);
        var (keep, size) = (0, 0L);
        while (keep < entries.Count && (size += entries[keep].Data.Length) <= BatchCharacters) keep++;
        if (keep < entries.Count) entries = entries.Take(Math.Max(1, keep)).ToList();
        peer.Waiting = entries.Count > 0;
        _out.Add((id, new Append(_storage.Term, previous, _storage.TermAt(previous), CommitIndex, entries)));
    }

    private void AdvanceCommit()
    {
        for (var index = _storage.LastIndex; index > CommitIndex && _storage.TermAt(index) == _storage.Term; index--)
        {
            if (VotersWhere(p => p.Matched >= index) >= Majority)
            {
                CommitIndex = index;
                // A leader that removed itself leaves once the others have that.
                if (!IsMember && (_configs.Count == 0 || _configs[^1].Index <= index))
                {
                    Role = RaftRole.Follower;
                    Leader = null;
                }

                return;
            }
        }
    }

    /// <summary>
    /// Adds an entry on the leader; null when this node is not the leader. It is committed once
    /// <see cref="TakeCommitted"/> gives back the same index with the same term.
    /// </summary>
    public (long Index, long Term)? Propose(string data, out List<(string To, RaftMessage Message)> messages)
    {
        return ProposeBatch([data], out messages);
    }

    /// <summary>Adds several entries with one write to disk; returns the index and term of the first, the others follow.</summary>
    public (long Index, long Term)? ProposeBatch(IReadOnlyList<string> data, out List<(string To, RaftMessage Message)> messages)
    {
        messages = [];
        if (Role != RaftRole.Leader || data.Count == 0 || data.Any(d => string.IsNullOrEmpty(d) || d.AsSpan().IndexOfAny('\n', '\r') >= 0))
        {
            return null;
        }

        var term = _storage.Term;
        var first = _storage.LastIndex + 1;
        AppendEntries([.. data.Select(d => new RaftEntry(term, d))]);
        AdvanceCommit();
        Replicate();
        messages = Drain();
        return (first, term);
    }

    /// <summary>After a restart: entries up to <paramref name="index"/> are known to have been committed before.</summary>
    public void RestoreCommit(long index) => CommitIndex = Math.Max(CommitIndex, Math.Min(index, _storage.LastIndex));

    /// <summary>Entries committed since the last call, in order, with their index.</summary>
    public List<(long Index, RaftEntry Entry)> TakeCommitted()
    {
        var result = new List<(long, RaftEntry)>();
        while (_applied < CommitIndex)
        {
            foreach (var entry in _storage.Entries(_applied + 1, (int)Math.Min(CommitIndex - _applied, 1024)))
            {
                result.Add((++_applied, entry));
            }
        }

        return result;
    }

    public List<(string To, RaftMessage Message)> Receive(string from, RaftMessage message, long nowMs)
    {
        // Messages of nodes this one does not know yet are heard: a new leader may be one of them.
        var voter = _peers.Contains(from, StringComparer.Ordinal);
        switch (message)
        {
            case RequestVote request:
            {
                // While a leader is being heard, a node that lost contact cannot force an election.
                if (Role == RaftRole.Leader || (_leaderHeardMs is { } heard && nowMs - heard < _timing.ElectionMinMs)) break;
                if (request.Pre)
                {
                    var last = (_storage.TermAt(_storage.LastIndex), _storage.LastIndex);
                    var would = request.Term > _storage.Term && (request.LastTerm, request.LastIndex).CompareTo(last) >= 0;
                    // A refusal carries this node's term, so that an old candidate catches up.
                    _out.Add((from, new Vote(would ? request.Term : _storage.Term, would, Pre: true)));
                    break;
                }

                CastVote(from, request.Term, request.LastIndex, request.LastTerm, nowMs);
                break;
            }

            case TransferVote request:
                CastVote(from, request.Term, request.LastIndex, request.LastTerm, nowMs);
                break;

            case TimeoutNow now:
                if (now.Term == _storage.Term && Role != RaftRole.Leader && IsMember)
                {
                    Role = RaftRole.Candidate;
                    Leader = null;
                    _preVoting = false;
                    _storage.SetState(now.Term + 1, Id);
                    _votes.Clear();
                    _votes.Add(Id);
                    ResetElection(nowMs);
                    if (_votes.Count >= Majority)
                    {
                        Lead(nowMs);
                    }
                    else
                    {
                        var request = new TransferVote(now.Term + 1, _storage.LastIndex, _storage.TermAt(_storage.LastIndex));
                        _out.AddRange(_peers.Select(p => (p, (RaftMessage)request)));
                    }
                }

                break;

            case Vote { Pre: true } vote:
                if (!vote.Granted && vote.Term > _storage.Term)
                {
                    StepDown(vote.Term);
                }
                else if (vote.Granted && voter && Role == RaftRole.Candidate && _preVoting && vote.Term == _storage.Term + 1)
                {
                    _votes.Add(from);
                    if (_votes.Count >= Majority) Elect(nowMs);
                }

                break;

            case Vote vote:
                if (vote.Term > _storage.Term)
                {
                    StepDown(vote.Term);
                }
                else if (Role == RaftRole.Candidate && !_preVoting && vote.Term == _storage.Term && vote.Granted && voter)
                {
                    _votes.Add(from);
                    if (_votes.Count >= Majority) Lead(nowMs);
                }

                break;

            case Append append:
                HandleAppend(from, append, nowMs);
                break;

            case Appended reply:
                HandleAppended(from, reply, nowMs);
                break;

            case SnapshotChunk chunk:
                if (chunk.Term < _storage.Term)
                {
                    _out.Add((from, new Appended(_storage.Term, false, _storage.LastIndex)));
                    break;
                }

                Follow(from, chunk.Term, nowMs);
                if (chunk.Index <= CommitIndex) _out.Add((from, new Appended(chunk.Term, true, chunk.Index)));
                else _chunk = (from, chunk);
                break;

            case Snapshotted taken:
                if (taken.Term > _storage.Term)
                {
                    StepDown(taken.Term);
                    ResetElection(nowMs);
                }
                else if (Role == RaftRole.Leader && taken.Term == _storage.Term && _followers.TryGetValue(from, out var follower))
                {
                    (follower.HeardMs, follower.Waiting, follower.Have) = (nowMs, false, taken.Have);
                    SendTo(from);
                }

                break;
        }

        return Drain();
    }

    private void HandleAppend(string from, Append append, long nowMs)
    {
        if (append.Term < _storage.Term)
        {
            _out.Add((from, new Appended(_storage.Term, false, _storage.LastIndex)));
            return;
        }

        Follow(from, append.Term, nowMs);
        // Entries already dropped here were committed, so they match: skip them.
        var floor = _storage.BaseIndex;
        if (append.PrevIndex < floor)
        {
            if (append.Entries.Count < floor - append.PrevIndex)
            {
                _out.Add((from, new Appended(append.Term, true, floor)));
                return;
            }

            append = append with { PrevIndex = floor, PrevTerm = _storage.TermAt(floor), Entries = [.. append.Entries.Skip((int)(floor - append.PrevIndex))] };
        }

        var last = _storage.LastIndex;
        if (append.PrevIndex > last || _storage.TermAt(append.PrevIndex) != append.PrevTerm)
        {
            _out.Add((from, new Appended(append.Term, false, Math.Max(0, Math.Min(last, append.PrevIndex - 1)))));
            return;
        }

        // Skip what is already here; drop a conflicting tail; append the rest.
        var next = 0;
        for (; next < append.Entries.Count; next++)
        {
            var index = append.PrevIndex + 1 + next;
            if (index > _storage.LastIndex) break;
            if (_storage.TermAt(index) != append.Entries[next].Term)
            {
                _storage.TruncateFrom(index);
                _configs.RemoveAll(c => c.Index >= index);
                Refresh();
                break;
            }
        }

        if (next < append.Entries.Count) AppendEntries([.. append.Entries.Skip(next)]);
        var matched = append.PrevIndex + append.Entries.Count;
        CommitIndex = Math.Max(CommitIndex, Math.Min(append.Commit, matched));
        _out.Add((from, new Appended(append.Term, true, matched)));
    }

    private void Follow(string leader, long term, long nowMs)
    {
        StepDown(term);
        Leader = leader;
        _leaderHeardMs = nowMs;
        ResetElection(nowMs);
    }

    private void HandleAppended(string from, Appended reply, long nowMs)
    {
        if (reply.Term > _storage.Term)
        {
            StepDown(reply.Term);
            ResetElection(nowMs);
            return;
        }

        if (Role != RaftRole.Leader || reply.Term != _storage.Term || !_followers.TryGetValue(from, out var peer)) return;
        var last = _storage.LastIndex;
        peer.HeardMs = nowMs;
        peer.Waiting = false;
        peer.Have = string.Empty;
        if (reply.Success)
        {
            peer.Matched = Math.Max(peer.Matched, Math.Min(reply.Index, last));
            peer.Next = peer.Matched + 1;
            var before = CommitIndex;
            AdvanceCommit();
            if (CommitIndex > before) Replicate(); // tell everyone at once
            else if (peer.Next <= last) SendTo(from);
        }
        else
        {
            // Less than it had before: it lost its disk. Lowering this only delays commits.
            peer.Matched = Math.Min(peer.Matched, reply.Index);
            peer.Next = Math.Max(Math.Min(reply.Index + 1, peer.Next - 1), peer.Matched + 1);
            SendTo(from);
        }
    }
}

/// <summary>
/// Wire format, one line per message, followed for <c>A</c> by one line per entry:
/// <c>V term lastIndex lastTerm</c>, <c>v term 0|1</c> (<c>P</c> and <c>p</c> for a pre-vote), <c>A term prevIndex prevTerm commit entries</c> then
/// <c>term data</c>, <c>a term 0|1 index</c>, <c>S term index lastTerm at 0|1 lines</c> then the lines,
/// <c>s term index have|-</c>.
/// </summary>
public static class RaftWire
{
    public static string Encode(RaftMessage message)
    {
        var inv = CultureInfo.InvariantCulture;
        switch (message)
        {
            case RequestVote r:
                return string.Create(inv, $"{(r.Pre ? 'P' : 'V')} {r.Term} {r.LastIndex} {r.LastTerm}\n");
            case Vote v:
                return string.Create(inv, $"{(v.Pre ? 'p' : 'v')} {v.Term} {(v.Granted ? 1 : 0)}\n");
            case Appended a:
                return string.Create(inv, $"a {a.Term} {(a.Success ? 1 : 0)} {a.Index}\n");
            case Append a:
                var text = new StringBuilder().Append(inv, $"A {a.Term} {a.PrevIndex} {a.PrevTerm} {a.Commit} {a.Entries.Count}\n");
                foreach (var entry in a.Entries) text.Append(inv, $"{entry.Term} {entry.Data}\n");
                return text.ToString();
            case SnapshotChunk s:
                var chunk = new StringBuilder().Append(inv, $"S {s.Term} {s.Index} {s.LastTerm} {s.At} {(s.Done ? 1 : 0)} {s.Lines.Count}\n");
                foreach (var line in s.Lines) chunk.Append(line).Append('\n');
                return chunk.ToString();
            case Snapshotted s:
                return string.Create(inv, $"s {s.Term} {s.Index} {(s.Have.Length == 0 ? "-" : s.Have)}\n");
            case TimeoutNow n:
                return string.Create(inv, $"N {n.Term}\n");
            case TransferVote t:
                return string.Create(inv, $"T {t.Term} {t.LastIndex} {t.LastTerm}\n");
            default:
                throw new ArgumentException("Unknown message.", nameof(message));
        }
    }

    /// <summary>Reads one message; <paramref name="nextLine"/> gives lines without their newline.</summary>
    public static async Task<RaftMessage> DecodeAsync(Func<ValueTask<string>> nextLine)
    {
        var words = (await nextLine().ConfigureAwait(false)).Split(' ');
        long Number(int i) => i < words.Length && long.TryParse(words[i], NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            ? n
            : throw new InvalidDataException("Bad cluster message.");
        switch (words)
        {
            case ["V" or "P", _, _, _]:
                return new RequestVote(Number(1), Number(2), Number(3), words[0] == "P");
            case ["v" or "p", _, _]:
                return new Vote(Number(1), Number(2) == 1, words[0] == "p");
            case ["N", _]:
                return new TimeoutNow(Number(1));
            case ["T", _, _, _]:
                return new TransferVote(Number(1), Number(2), Number(3));
            case ["a", _, _, _]:
                return new Appended(Number(1), Number(2) == 1, Number(3));
            case ["s", _, _, _]:
                return new Snapshotted(Number(1), Number(2), words[3] == "-" ? string.Empty : words[3]);
            case ["S", _, _, _, _, _, _]:
            {
                if (Number(6) > RaftNode.Batch) throw new InvalidDataException("Bad cluster message.");
                var lines = new List<string>();
                for (var i = 0; i < Number(6); i++) lines.Add(await nextLine().ConfigureAwait(false));
                return new SnapshotChunk(Number(1), Number(2), Number(3), Number(4), Number(5) == 1, lines);
            }
            case ["A", _, _, _, _, _]:
                var count = Number(5);
                if (count > RaftNode.Batch) throw new InvalidDataException("Bad cluster message.");
                var entries = new List<RaftEntry>();
                for (var i = 0; i < count; i++)
                {
                    var line = await nextLine().ConfigureAwait(false);
                    var space = line.IndexOf(' ');
                    if (space < 0 || !long.TryParse(line.AsSpan(0, space), out var term)) throw new InvalidDataException("Bad cluster message.");
                    entries.Add(new RaftEntry(term, line[(space + 1)..]));
                }

                return new Append(Number(1), Number(2), Number(3), Number(4), entries);
            default:
                throw new InvalidDataException("Bad cluster message.");
        }
    }
}
