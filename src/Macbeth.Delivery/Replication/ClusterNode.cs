using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading.Channels;
using Macbeth.Core;

namespace Macbeth.Delivery.Replication;

/// <summary>This node is not the leader: publish to <see cref="Leader"/>, when one is known.</summary>
public sealed class NotLeaderException(string? leader)
    : IOException(leader is null ? "Not the leader, and no leader is known." : $"Not the leader: publish to '{leader}'.")
{
    public string? Leader { get; } = leader;
}

/// <summary>Certificates for mutual TLS between nodes; both sides verify the other against <paramref name="Authority"/>.</summary>
public sealed record ClusterTls(X509Certificate2 Server, X509Certificate2 Client, X509Certificate2 Authority);

public sealed record ClusterOptions
{
    public required string NodeId { get; init; }

    /// <summary>Address the other nodes connect to, <c>host:port</c> (an IP address or <c>0.0.0.0</c>).</summary>
    public required string Listen { get; init; }

    /// <summary>The other members: node id to <c>host:port</c>.</summary>
    public required IReadOnlyDictionary<string, string> Peers { get; init; }

    /// <summary>Shared secret of the cluster, at least 16 characters.</summary>
    public required string Token { get; init; }

    /// <summary>Required unless every address is on this machine.</summary>
    public ClusterTls? Tls { get; init; }

    /// <summary>
    /// Entries applied between two snapshots; each one lets the replicated log drop its head. A log larger than
    /// <see cref="SnapshotLogBytes"/> takes one earlier.
    /// </summary>
    public long SnapshotEntries { get; init; } = 10_000;

    /// <summary>
    /// Shortest wait without a leader before an election (the longest is twice this). Longer on slow or busy
    /// machines: fewer elections for nothing, a slower failover. 150 ms to 60 s.
    /// </summary>
    public TimeSpan ElectionTimeout { get; init; } = TimeSpan.FromMilliseconds(600);

    public long SnapshotLogBytes { get; init; } = 256 * 1024 * 1024;

    /// <summary>This node is being added to a running cluster: it has no vote until the leader admits it.</summary>
    public bool Join { get; init; }

    public TimeSpan CommitTimeout { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Replication groups of the partitions, each with a leader of its own; 0 (default) keeps every partition in the one
    /// replicated log. The same on every node, and it cannot change once the cluster has data. With groups, a
    /// transaction cannot publish to partitioned topics.
    /// </summary>
    public int PartitionGroups { get; init; }
}

/// <summary>
/// Cluster mode: the broker is a replica of a Raft log, with automatic failover. Every change (messages, queues,
/// streams, exchanges, partitioned topics, group offsets, transactions) is accepted by the leader only, returns once a
/// majority has it on disk, and is applied by every node in the same order. The broker is rebuilt from that log at
/// start, so it needs <see cref="BrokerOptions.Replicated"/>. Same data and wire format as the Rust server.
/// </summary>
public sealed class ClusterNode : IDisposable
{
    private const int MaxLine = 4 * 1024 * 1024;
    private const int MaxEntry = 3 * 1024 * 1024;

    private readonly MacbethBroker _broker;
    private readonly ClusterOptions _options;
    private readonly object _gate = new();
    private readonly RaftNode _raft;
    private readonly FileRaftStorage _storage;
    private readonly TcpListener? _listener; // the partition groups are reached through the listener of the node
    private readonly ClusterNode? _meta; // set in a partition group
    private readonly int _group;
    private ClusterNode[] _groups = [];
    private int _roundRobin;
    private readonly CancellationTokenSource _stop = new();
    private readonly Dictionary<string, (string Address, Channel<RaftMessage> Messages)> _peers = new(StringComparer.Ordinal);
    private readonly Dictionary<long, (long Term, TaskCompletionSource<Outcome> Answer)> _waiting = [];
    // Commands not yet proposed. Whoever takes the lock proposes all of them with one write to disk.
    private readonly ConcurrentQueue<(string Data, TaskCompletionSource<Outcome> Answer)> _pending = new();
    private readonly ConcurrentDictionary<string, bool> _foreign = new(StringComparer.Ordinal);
    private readonly string _marker;
    private readonly string _directory;
    private SnapshotMeta _snapshot;
    private List<string> _snapshotLines = []; // the state lines of that snapshot, sent to nodes that need it
    private MacbethBroker.SnapshotInstall? _installing;
    private bool _trimmed;
    private bool _converted;
    private long _delivered; // entries up to here were applied by an earlier run: their messages were announced then
    private long _saved; // _delivered is saved from time to time, not at every commit: that would slow every publish down
    private long _savedAt;
    private readonly ConcurrentDictionary<TcpClient, bool> _incoming = new();
    private readonly System.Diagnostics.Stopwatch _clock = System.Diagnostics.Stopwatch.StartNew();
    private bool _disposed;

    private ClusterNode(MacbethBroker broker, ClusterOptions options, ClusterNode? parent, int group)
    {
        _broker = broker;
        _options = options;
        (_meta, _group) = (parent, group);
        if (parent is null)
        {
            var colon = options.Listen.LastIndexOf(':');
            _listener = new TcpListener(IPAddress.Parse(options.Listen[..colon]), int.Parse(options.Listen[(colon + 1)..], CultureInfo.InvariantCulture));
            _listener.Start();
        }

        _directory = Path.Combine(broker.DataDirectory, "raft");
        _storage = new FileRaftStorage(_directory);
        if (MacbethBroker.ReadSnapshot(_directory) is var (meta, lines))
        {
            (_snapshot, _snapshotLines) = (meta, lines);
            // Stopped between saving a snapshot and fixing the log.
            if (meta.Index > _storage.LastIndex || _storage.TermAt(meta.Index) != meta.Term && meta.Index >= _storage.BaseIndex)
            {
                _storage.Reset(meta.Index, meta.Term);
            }
        }

        if (_storage.BaseIndex > _snapshot.Index)
        {
            throw new InvalidDataException("The replicated log starts after the snapshot: the data directory is damaged.");
        }

        var election = Math.Clamp((long)options.ElectionTimeout.TotalMilliseconds, 150, 60_000);
        _raft = new RaftNode(options.NodeId, options.Peers.Keys, _storage, 0, new RaftTiming(election, election * 2, Math.Max(20, election / 6)));
        if (options.Join) _raft.Join();
        _raft.SetBaseConfig(Configuration(_snapshotLines));
        if (_snapshot.Index > 0)
        {
            broker.LoadState(_snapshotLines); // the broker has already cut its logs back to the snapshot
            _raft.RestoreApplied(_snapshot.Index);
        }

        _marker = Path.Combine(broker.DataDirectory, "raft", "raft.applied");
        _delivered = File.Exists(_marker) && long.TryParse(File.ReadAllText(_marker), out var applied) ? applied : 0;
        _raft.RestoreCommit(_delivered);
        _delivered = Math.Max(_delivered, _snapshot.Index);
        _saved = _delivered;
    }

    /// <summary>What became of a proposed command; <c>Lost</c> when another leader's entry took its place.</summary>
    private sealed record Outcome(bool Lost, object? Result = null, Exception? Error = null);

    public static ClusterNode Start(MacbethBroker broker, ClusterOptions options)
    {
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(options);
        if (!Name(options.NodeId) || options.Peers.Keys.Any(p => !Name(p) || p == options.NodeId))
        {
            throw new ArgumentException("Node names are 1-64 letters, digits, '-', '_' or '.', and all different.");
        }

        if (options.Token is null || options.Token.Length < 16 || options.Token.Any(char.IsWhiteSpace))
        {
            throw new ArgumentException("The cluster token needs at least 16 characters without spaces.");
        }

        if (options.Tls is null)
        {
            if (!Loopback(options.Listen) || !options.Peers.Values.All(Loopback))
            {
                throw new ArgumentException("Cluster traffic off this machine needs TLS.");
            }
        }

        if (!broker.Replicated)
        {
            throw new InvalidOperationException("A cluster node needs a broker created with BrokerOptions.Replicated.");
        }

        // The replicated log must be the only source of the data.
        if (!File.Exists(Path.Combine(broker.DataDirectory, "raft", "raft.log"))
            && (broker.Log.NextOffset > 0 || broker.ListQueues().Count > 0 || broker.ListStreams().Count > 0 || broker.ListPartitionedTopics().Count > 0))
        {
            throw new InvalidOperationException("Cluster mode needs an empty data directory.");
        }

        RecordGroups(broker.DataDirectory, options.PartitionGroups);
        var node = new ClusterNode(broker, options, null, 0);
        broker.Cluster = node;
        node.Open();
        node._groups = [.. Enumerable.Range(0, options.PartitionGroups)
            .Select(g => new ClusterNode(broker.OpenShard(g), options with { PartitionGroups = 0 }, node, g))];
        foreach (var group in node._groups)
        {
            group._broker.Cluster = group;
            group.Open();
        }

        _ = Task.Run(node.AcceptLoopAsync);
        foreach (var one in node._groups.Append(node)) _ = Task.Run(one.TickLoopAsync);
        foreach (var group in node._groups) _ = Task.Run(group.SuperviseLoopAsync);
        return node;
    }

    private void Open()
    {
        lock (_gate)
        {
            foreach (var (id, address) in _options.Peers) Link(id, address);
            LearnAddresses();
            Apply();
        }
    }

    /// <summary>The number of groups decides where the records of a partition are: it is fixed with the first start.</summary>
    private static void RecordGroups(string dataDirectory, int groups)
    {
        if (groups is < 0 or > MaxPartitionGroups) throw new ArgumentException($"A cluster has 0 to {MaxPartitionGroups} partition groups.");
        var marker = Path.Combine(dataDirectory, "raft", "groups");
        var had = File.Exists(marker) ? int.Parse(File.ReadAllText(marker), CultureInfo.InvariantCulture)
            : File.Exists(Path.Combine(dataDirectory, "raft", "raft.log")) ? 0
            : groups;
        if (had != groups) throw new InvalidOperationException($"This data directory has {had} partition groups: that number cannot change.");
        Directory.CreateDirectory(Path.Combine(dataDirectory, "raft"));
        PartitionedTopic.WriteAtomic(marker, groups.ToString(CultureInfo.InvariantCulture));
    }

    // ---- partition groups ----

    public const int MaxPartitionGroups = 64;

    public int PartitionGroups => _groups.Length;

    /// <summary>The group that replicates a partition: the same on every node, .NET or Rust.</summary>
    public int GroupOf(string topic, int partition) => (int)(((long)PartitionedTopic.KeyHash(topic) + partition) % _groups.Length);

    /// <summary>The node that takes the publishes of a partition, when known.</summary>
    public string? PartitionLeader(string topic, int partition) => _groups.Length == 0 ? Leader : _groups[GroupOf(topic, partition)].Leader;

    /// <summary>This node's copy of the partition; null until its first record arrives.</summary>
    internal PartitionedTopic? Shard(string topic, int partition) =>
        _groups[GroupOf(topic, partition)]._broker.GetPartitionedTopic(topic) is { } shard && partition < shard.PartitionCount ? shard : null;

    /// <summary>Retention of the partitions held by the groups; each group's leader decides for it.</summary>
    internal int RetainPartitions() => _groups.Sum(g => g._broker.ApplyRetention());

    /// <summary>
    /// Publishes to the group of the message's partition. A key decides the partition; without one, a partition this
    /// node leads takes it, or, for a producer with sequence numbers, one that a retry finds again.
    /// </summary>
    internal PublishedMessage PublishPartitioned(string topic, int partitions, MessageEnvelope e, string? producerId, long sequence)
    {
        int partition;
        if (e.Key is { } key)
        {
            partition = (int)(PartitionedTopic.KeyHash(key) % (uint)partitions);
        }
        else if (producerId is not null)
        {
            partition = (int)(PartitionedTopic.KeyHash(string.Create(CultureInfo.InvariantCulture, $"{producerId}/{sequence}")) % (uint)partitions);
        }
        else
        {
            var led = Enumerable.Range(0, partitions).Where(p => _groups[GroupOf(topic, p)].Role == RaftRole.Leader).ToList();
            if (led.Count == 0) throw new NotLeaderException(PartitionLeader(topic, 0));
            partition = led[(int)((uint)Interlocked.Increment(ref _roundRobin) % (uint)led.Count)];
        }

        var group = _groups[GroupOf(topic, partition)];
        group.RequireLeader();
        group.EnsureTopic(topic, partitions);
        return (PublishedMessage)group.Execute(string.Create(CultureInfo.InvariantCulture,
            $"PQ {partition} {producerId ?? "-"} {sequence} {e.TimestampMs} {Base64(topic)} {(e.Key is null ? "-" : "=" + Base64(e.Key))} {Convert.ToBase64String(e.Payload.Span)}"))!;
    }

    private static string Base64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    /// <summary>A group learns of a topic, or of its new partitions, from its own log: no order between logs matters.</summary>
    private void EnsureTopic(string topic, int partitions)
    {
        var shard = _broker.GetPartitionedTopic(topic);
        if (shard is null)
        {
            Execute(string.Create(CultureInfo.InvariantCulture, $"PC {topic} {partitions}"));
        }
        else if (shard.PartitionCount < partitions)
        {
            Execute(string.Create(CultureInfo.InvariantCulture, $"PG {topic} {partitions}"));
        }
    }

    private string? AddressOf(string id)
    {
        lock (_gate)
        {
            var added = (_raft.Config?.Split(' ').Skip(2) ?? []).FirstOrDefault(p => p.StartsWith(id + "=", StringComparison.Ordinal));
            return added?[(id.Length + 1)..] ?? _options.Peers.GetValueOrDefault(id);
        }
    }

    /// <summary>The leader of a group gives it the members of the cluster, and hands over to the node meant to lead it.</summary>
    private void Supervise()
    {
        if (Role != RaftRole.Leader) return;
        var wanted = _meta!.Members;
        var members = Members;
        if (wanted.Except(members, StringComparer.Ordinal).FirstOrDefault() is { } missing)
        {
            if (_meta.AddressOf(missing) is { } address) AddNode(missing, address);
        }
        else if (members.Except(wanted, StringComparer.Ordinal).FirstOrDefault() is { } extra)
        {
            RemoveNode(extra);
        }
        else
        {
            // Spread over the nodes, so that each does part of the work.
            var preferred = members[_group % members.Count];
            lock (_gate)
            {
                if (!_disposed && preferred != _options.NodeId) Send(_raft.TransferLeadership(preferred));
            }
        }
    }

    private async Task SuperviseLoopAsync()
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(500));
        try
        {
            while (await timer.WaitForNextTickAsync(_stop.Token).ConfigureAwait(false))
            {
                try
                {
                    Supervise();
                }
                catch (Exception ex) when (ex is IOException or TimeoutException or InvalidOperationException or ArgumentException)
                {
                    // not the leader any more, or the node is not reachable: again later
                }
            }
        }
        catch (OperationCanceledException)
        {
            // stopping
        }
    }

    private static bool Name(string name) => name.Length is >= 1 and <= 64 && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.');

    private static bool Loopback(string address)
    {
        var host = address[..address.LastIndexOf(':')].Trim('[', ']');
        return IPAddress.TryParse(host, out var ip) ? IPAddress.IsLoopback(ip) : Dns.GetHostAddresses(host).All(IPAddress.IsLoopback);
    }

    /// <summary>Starts sending to a node. Called with the lock held.</summary>
    private void Link(string id, string address)
    {
        if (_peers.TryGetValue(id, out var old))
        {
            if (old.Address == address) return;
            old.Messages.Writer.TryComplete();
        }

        var channel = Channel.CreateBounded<RaftMessage>(new BoundedChannelOptions(64) { FullMode = BoundedChannelFullMode.DropWrite });
        _peers[id] = (address, channel);
        _ = Task.Run(() => SendLoopAsync(address, channel.Reader));
    }

    /// <summary>Connects to the nodes a configuration names. Called with the lock held.</summary>
    private void LearnAddresses()
    {
        foreach (var part in _raft.Config?.Split(' ').Skip(2) ?? [])
        {
            var (id, address) = (part[..part.IndexOf('=')], part[(part.IndexOf('=') + 1)..]);
            // Without TLS the cluster stays on this machine.
            if (id != _options.NodeId && (_options.Tls is not null || Loopback(address))) Link(id, address);
        }
    }

    /// <summary>The configuration an <c>MB</c> line of a snapshot holds.</summary>
    private static string? Configuration(IReadOnlyList<string> lines) =>
        lines.FirstOrDefault(l => l.StartsWith("MB ", StringComparison.Ordinal)) is { } line ? "CF " + line[3..] : null;

    /// <summary>The voters, sorted.</summary>
    public IReadOnlyList<string> Members
    {
        get { lock (_gate) return _raft.Members; }
    }

    /// <summary>
    /// Adds a voter, while the cluster runs: the new node, started with <see cref="ClusterOptions.Join"/>, is filled
    /// first so that the cluster does not wait for it. Call on the leader.
    /// </summary>
    public void AddNode(string id, string address, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(address);
        if (!Name(id) || address.Any(char.IsWhiteSpace) || !address.Contains(':')) throw new ArgumentException("A node name and its host:port are needed.");
        if (_options.Tls is null && !Loopback(address)) throw new ArgumentException("Cluster traffic off this machine needs TLS.");
        lock (_gate)
        {
            if (_raft.Role != RaftRole.Leader) throw new NotLeaderException(_raft.Leader);
            if (_raft.Members.Contains(id, StringComparer.Ordinal)) throw new InvalidOperationException($"'{id}' is already a member.");
            Link(id, address);
            Send(_raft.AddLearner(id));
        }

        try
        {
            Change(id, address, timeout ?? TimeSpan.FromSeconds(60));
        }
        catch
        {
            lock (_gate) _raft.RemoveLearner(id);
            throw;
        }
    }

    /// <summary>Removes a voter, the leader itself included. Call on the leader, then stop the removed node.</summary>
    public void RemoveNode(string id)
    {
        var members = Members;
        if (!members.Contains(id, StringComparer.Ordinal) || members.Count < 2) throw new InvalidOperationException($"'{id}' is not a member, or the only one.");
        // The groups of a removed leader elect another without it: the others must be a majority of what there was.
        if (_groups.Length > 0 && members.Count < 3) throw new InvalidOperationException("With partition groups at least two nodes must remain.");
        Change(id, null, _options.CommitTimeout);
    }

    /// <summary>
    /// Proposes the configuration with the node added (at <paramref name="address"/>, once it has caught up) or
    /// removed, and waits until it is committed.
    /// </summary>
    private void Change(string id, string? address, TimeSpan timeout)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        (long Index, long Term)? proposed = null;
        while (true)
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (proposed is var (index, term))
                {
                    // Dropped with a snapshot: that only happens once it is applied.
                    if (_storage.BaseIndex >= index || (_raft.CommitIndex >= index && _storage.TermAt(index) == term)) return;
                }
                else
                {
                    if (_raft.Role != RaftRole.Leader) throw new NotLeaderException(_raft.Leader);
                    if (address is null || _raft.Matched(id) >= _raft.CommitIndex)
                    {
                        if (_raft.ProposeConfig(ConfigurationEntry(id, address), out var messages) is { } at) proposed = (at, _storage.TermAt(at));
                        Send(messages);
                        Apply();
                        if (proposed is not null) continue;
                    }
                }
            }

            if (clock.Elapsed >= timeout) throw new TimeoutException("The change of members was not committed in time.");
            Thread.Sleep(20);
        }
    }

    /// <summary>
    /// <c>CF members [node=address ...]</c>: the current configuration with the node added or removed. The addresses
    /// are those of the nodes added since the start.
    /// </summary>
    private string ConfigurationEntry(string id, string? address)
    {
        var members = _raft.Members.Where(m => m != id).ToList();
        var addresses = (_raft.Config?.Split(' ').Skip(2) ?? []).Where(p => !p.StartsWith(id + "=", StringComparison.Ordinal)).ToList();
        if (address is not null)
        {
            members.Add(id);
            members.Sort(StringComparer.Ordinal);
            addresses.Add($"{id}={address}");
        }

        return string.Join(' ', new[] { "CF", string.Join(',', members) }.Concat(addresses));
    }

    public string NodeId => _options.NodeId;

    public RaftRole Role
    {
        get { lock (_gate) return _raft.Role; }
    }

    public string? Leader
    {
        get { lock (_gate) return _raft.Leader; }
    }

    public long Term
    {
        get { lock (_gate) return _raft.Term; }
    }

    private string Implementation => _broker.PortableConfigured ? "dotnet-portable" : "dotnet";

    /// <summary>True when some node of the cluster applies other commands: queues and streams would not mean the same on it.</summary>
    internal bool IsMixed => !_foreign.IsEmpty && Members.Any(_foreign.ContainsKey);

    /// <summary>Group membership and checks are the leader's alone.</summary>
    internal void RequireLeader()
    {
        lock (_gate)
        {
            if (_raft.Role != RaftRole.Leader) throw new NotLeaderException(_raft.Leader);
        }
    }

    /// <summary>Replicates a message and returns its offset once a majority has it.</summary>
    public long Publish(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        _broker.Log.Validate(envelope);
        return (long)Execute(Encode(envelope))!;
    }

    /// <summary>Replicates a command and returns what applying it gives, once a majority has it.</summary>
    internal object? Execute(string data)
    {
        if (data.Length > MaxEntry)
        {
            throw new ArgumentException("The command is too large for the replicated log.");
        }

        var answer = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending.Enqueue((data, answer));
        lock (_gate)
        {
            Flush();
        }

        if (!answer.Task.Wait(_options.CommitTimeout))
        {
            throw new TimeoutException("No majority answered in time: the command may or may not be committed.");
        }

        var outcome = answer.Task.Result;
        if (outcome.Lost) throw new NotLeaderException(Leader);
        if (outcome.Error is { } error) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
        return outcome.Result;
    }

    /// <summary>Proposes what is waiting, all of it with one write to disk. Called with the lock held.</summary>
    private void Flush()
    {
        var batch = new List<(string Data, TaskCompletionSource<Outcome> Answer)>();
        while (_pending.TryDequeue(out var item)) batch.Add(item);
        if (batch.Count == 0) return;
        if (_disposed || _raft.ProposeBatch(batch.ConvertAll(b => b.Data), out var messages) is not { } first)
        {
            batch.ForEach(b => b.Answer.TrySetResult(new Outcome(Lost: true)));
            return;
        }

        for (var i = 0; i < batch.Count; i++) _waiting[first.Index + i] = (first.Term, batch[i].Answer);
        Send(messages);
        Apply();
    }

    private static string Encode(MessageEnvelope e)
    {
        static string B(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));
        return string.Create(CultureInfo.InvariantCulture,
            $"{e.DeliveryQos} {e.TimestampMs} {B(e.Topic)} {(e.Key is null ? "-" : "=" + B(e.Key))} {Convert.ToBase64String(e.Payload.Span)}{(e.Properties.IsEmpty ? "" : " " + Convert.ToBase64String(e.Properties.Span))}");
    }

    private static MessageEnvelope Decode(string[] f)
    {
        static string Text(string base64) => Encoding.UTF8.GetString(Convert.FromBase64String(base64));
        if (f.Length is not (5 or 6)) throw new InvalidDataException("Bad cluster entry.");
        return new MessageEnvelope(Text(f[2]), Convert.FromBase64String(f[4]), long.Parse(f[1], CultureInfo.InvariantCulture), f[3] == "-" ? null : Text(f[3][1..]))
        {
            DeliveryQos = byte.Parse(f[0], CultureInfo.InvariantCulture),
            Properties = f.Length == 6 ? Convert.FromBase64String(f[5]) : default(ReadOnlyMemory<byte>),
        };
    }

    /// <summary>Applies what became committed. Called with the lock held, so entries are applied in order.</summary>
    private void Apply()
    {
        var committed = _raft.TakeCommitted();
        foreach (var (index, entry) in committed)
        {
            // An empty entry starts a term, a CF one changes the voters: Raft itself acts on it.
            var outcome = entry.Data.Length == 0 || entry.Data.StartsWith("CF ", StringComparison.Ordinal) ? new Outcome(Lost: false) : ApplyEntry(entry.Data, announce: index > _delivered);
            if (_waiting.Remove(index, out var waiter))
            {
                waiter.Answer.TrySetResult(waiter.Term == entry.Term ? outcome : new Outcome(Lost: true));
            }
        }

        if (committed.Count > 0) _delivered = Math.Max(_delivered, committed[^1].Index);
        SaveSnapshot();
    }

    /// <summary>
    /// From time to time saves the state and drops the head of the replicated log. The message logs are not copied:
    /// see <see cref="MacbethBroker.ExportState"/>. Called with the lock held, between two entries.
    /// </summary>
    private void SaveSnapshot()
    {
        var applied = _raft.AppliedIndex;
        var since = applied - _snapshot.Index;
        var large = _storage.SizeBytes > _options.SnapshotLogBytes && since >= 16;
        if (_installing is not null || since <= 0 || (since < _options.SnapshotEntries && !large && !_trimmed)) return;
        try
        {
            var lines = _broker.ExportState();
            var config = _raft.ConfigAt(applied);
            if (config is not null) lines.Add("MB " + config[3..]);
            _broker.SyncLogs(_snapshot.Main, MacbethBroker.LogPositions(_snapshotLines));
            var meta = new SnapshotMeta(applied, _storage.TermAt(applied), _broker.Log.NextOffset);
            MacbethBroker.WriteSnapshot(_directory, meta, lines);
            (_snapshot, _snapshotLines) = (meta, lines);
            _trimmed = false;
            _raft.SetBaseConfig(config);
            _broker.Reclaim(); // no restart can need what is before the starts saved just now
            // A few entries stay, for followers just behind.
            _storage.Compact(applied - Math.Min(_options.SnapshotEntries / 4, 1000));
            if (_converted || _storage.SizeBytes > _options.SnapshotLogBytes) _storage.Compact(applied);
            _converted = false;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // The log stays whole until a later attempt succeeds.
            Console.Error.WriteLine($"cluster: snapshot not saved: {ex.Message}");
        }
    }

    /// <summary>Takes in a chunk of a snapshot from the leader. Called with the lock held.</summary>
    private List<(string To, RaftMessage Message)> TakeChunk(string from, SnapshotChunk chunk)
    {
        Replicating.Applying = true; // what the chunk changes is local
        try
        {
            var install = _installing ??= new MacbethBroker.SnapshotInstall(_broker, chunk.Index);
            install.Take(chunk.Index, chunk.At, chunk.Lines).ForEach(_broker.RaisePublished);
            if (!install.Complete(chunk.Done, chunk.At, chunk.Lines.Count))
            {
                return _raft.ChunkTaken(from, chunk, install.Have());
            }

            _broker.LoadState(install.Lines);
            _broker.SyncLogs(_snapshot.Main, MacbethBroker.LogPositions(_snapshotLines));
            var meta = new SnapshotMeta(chunk.Index, chunk.LastTerm, _broker.Log.NextOffset);
            MacbethBroker.WriteSnapshot(_directory, meta, install.Lines);
            (_snapshot, _snapshotLines, _installing) = (meta, install.Lines, null);
            _broker.Reclaim();
            _raft.SetBaseConfig(Configuration(install.Lines));
            var replies = _raft.Installed(from, chunk);
            _delivered = Math.Max(_delivered, chunk.Index);
            foreach (var index in _waiting.Keys.Where(i => i <= chunk.Index).ToList())
            {
                _waiting.Remove(index, out var waiter);
                waiter.Answer.TrySetResult(new Outcome(Lost: true));
            }

            return replies;
        }
        finally
        {
            Replicating.Applying = false;
        }
    }

    private List<(string To, RaftMessage Message)> Receive(string from, RaftMessage message, long now)
    {
        // Entries of the log are about to be applied: what a snapshot had added so far goes away first.
        if (message is Append && _installing is { } unfinished)
        {
            Replicating.Applying = true;
            try
            {
                unfinished.Abort();
                _installing = null;
            }
            finally
            {
                Replicating.Applying = false;
            }
        }

        var replies = _raft.Receive(from, message, now);
        if (_raft.TakeChunk() is var (leader, chunk)) replies.AddRange(TakeChunk(leader, chunk));
        return replies;
    }

    /// <summary>Not flushed: after a crash a few messages may be delivered to subscribers again.</summary>
    private void SaveMarker()
    {
        if (_delivered <= _saved) return;
        File.WriteAllText(_marker, _delivered.ToString(CultureInfo.InvariantCulture));
        _saved = _delivered;
    }

    private Outcome ApplyEntry(string data, bool announce)
    {
        var published = new List<MessageEnvelope>();
        Outcome outcome;
        Replicating.Applying = true;
        Replicating.Published = published;
        try
        {
            var f = data.Split(' ');
            outcome = new Outcome(false, f[0] is "0" or "1" or "2" ? _broker.ApplyReplicated(Decode(f)) : _broker.ApplyCommand(f));
            _trimmed |= f[0] is "LT" or "CV"; // a snapshot follows, so that the files can go
            _converted |= f[0] == "CV"; // and no node is sent what was written before
        }
        catch (Exception ex) when (ex is ArgumentException or KeyNotFoundException or InvalidOperationException or NotSupportedException)
        {
            // A refused command is refused alike by every node.
            outcome = new Outcome(false, Error: ex);
        }
        finally
        {
            Replicating.Applying = false;
            Replicating.Published = null;
            Replicating.Time = null;
            Replicating.Nonce = null;
        }

        if (announce) published.ForEach(_broker.RaisePublished);
        return outcome;
    }

    private void Send(List<(string To, RaftMessage Message)> messages)
    {
        foreach (var (to, message) in messages)
        {
            var message2 = message;
            if (message is SnapshotChunk request)
            {
                var (at, done, lines) = _broker.Chunk(_snapshot, _snapshotLines, request.Have);
                message2 = request with { Index = _snapshot.Index, LastTerm = _snapshot.Term, At = at, Done = done, Lines = lines, Have = string.Empty };
            }

            // A full queue means the peer is slow or away: the message is dropped, Raft sends it again.
            if (_peers.TryGetValue(to, out var link)) link.Messages.Writer.TryWrite(message2);
        }
    }

    private void Step(Func<RaftNode, long, List<(string To, RaftMessage Message)>> run)
    {
        lock (_gate)
        {
            if (_disposed) return;
            try
            {
                Send(run(_raft, _clock.ElapsedMilliseconds));
                LearnAddresses();
                Apply();
                if (_clock.ElapsedMilliseconds - _savedAt >= 200)
                {
                    _savedAt = _clock.ElapsedMilliseconds;
                    SaveMarker();
                }
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException or FormatException)
            {
                // Going on would leave this node different from the others: it leaves the cluster until restarted.
                Console.Error.WriteLine($"cluster: stopping this node: {ex.Message}");
                _ = Task.Run((_meta ?? this).Dispose);
            }
        }
    }

    private async Task TickLoopAsync()
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(20));
        try
        {
            while (await timer.WaitForNextTickAsync(_stop.Token).ConfigureAwait(false))
            {
                Step((raft, now) => raft.Tick(now));
            }
        }
        catch (OperationCanceledException)
        {
            // stopping
        }
    }

    private async Task<(TcpClient, Stream)> ConnectAsync(string address)
    {
        var colon = address.LastIndexOf(':');
        var host = address[..colon].Trim('[', ']');
        var tcp = await DialAsync(host, int.Parse(address[(colon + 1)..], CultureInfo.InvariantCulture)).ConfigureAwait(false);
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            timeout.CancelAfter(TimeSpan.FromSeconds(2));
            Stream stream = tcp.GetStream();
            if (_options.Tls is { } tls)
            {
                var secure = new SslStream(stream, false, (_, certificate, _, errors) => Trusted(certificate, errors, tls.Authority));
                await secure.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
                {
                    TargetHost = host,
                    ClientCertificates = [tls.Client],
                }, timeout.Token).ConfigureAwait(false);
                stream = secure;
            }

            var groups = (_meta ?? this)._options.PartitionGroups;
            var channel = groups == 0 ? string.Empty : string.Create(CultureInfo.InvariantCulture, $" {(_meta is null ? "-" : _group.ToString(CultureInfo.InvariantCulture))}/{groups}");
            await stream.WriteAsync(Encoding.UTF8.GetBytes($"HELLO {_options.NodeId} {_options.Token} {Implementation}{channel}\n"), timeout.Token).ConfigureAwait(false);
            return (tcp, stream);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    /// <summary>
    /// A name may have several addresses (localhost: ::1 and 127.0.0.1). Each gets a short time of its own: on Windows
    /// a refused connection takes about two seconds to fail.
    /// </summary>
    private async Task<TcpClient> DialAsync(string host, int port)
    {
        var addresses = await Dns.GetHostAddressesAsync(host, _stop.Token).ConfigureAwait(false);
        foreach (var address in addresses)
        {
            var tcp = new TcpClient(address.AddressFamily) { NoDelay = true };
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            timeout.CancelAfter(TimeSpan.FromMilliseconds(250));
            try
            {
                await tcp.ConnectAsync(address, port, timeout.Token).ConfigureAwait(false);
                return tcp;
            }
            catch (Exception ex) when (ex is SocketException || (ex is OperationCanceledException && !_stop.IsCancellationRequested))
            {
                tcp.Dispose();
            }
        }

        throw new IOException($"Cannot reach {host}:{port}.");
    }

    private static bool Trusted(X509Certificate? certificate, SslPolicyErrors errors, X509Certificate2 authority)
    {
        // The chain is checked against the cluster authority only; a wrong host name is still refused.
        if (certificate is null || (errors & SslPolicyErrors.RemoteCertificateNameMismatch) != 0) return false;
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(authority);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        return chain.Build(new X509Certificate2(certificate));
    }

    private async Task SendLoopAsync(string address, ChannelReader<RaftMessage> messages)
    {
        TcpClient? tcp = null;
        Stream? stream = null;
        try
        {
            await foreach (var message in messages.ReadAllAsync(_stop.Token).ConfigureAwait(false))
            {
                try
                {
                    if (stream is null) (tcp, stream) = await ConnectAsync(address).ConfigureAwait(false);
                    await stream.WriteAsync(Encoding.UTF8.GetBytes(RaftWire.Encode(message)), _stop.Token).ConfigureAwait(false);
                    await stream.FlushAsync(_stop.Token).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is IOException or SocketException or System.Security.Authentication.AuthenticationException
                    || (ex is OperationCanceledException && !_stop.IsCancellationRequested))
                {
                    tcp?.Dispose();
                    (tcp, stream) = (null, null);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // stopping
        }
        finally
        {
            tcp?.Dispose();
        }
    }

    private async Task AcceptLoopAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                var tcp = await _listener!.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
                _ = Task.Run(() => ReceiveAsync(tcp));
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
            {
                return;
            }
        }
    }

    private async Task ReceiveAsync(TcpClient tcp)
    {
        _incoming[tcp] = true;
        try
        {
            using var greeting = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            greeting.CancelAfter(TimeSpan.FromSeconds(5));
            Stream stream = tcp.GetStream();
            if (_options.Tls is { } tls)
            {
                var secure = new SslStream(stream, false, (_, certificate, _, errors) => Trusted(certificate, errors, tls.Authority));
                await secure.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = tls.Server,
                    ClientCertificateRequired = true,
                }, greeting.Token).ConfigureAwait(false);
                stream = secure;
            }

            var buffer = new byte[64 * 1024];
            var (start, end) = (0, 0);
            var line = new MemoryStream();
            var limit = 512; // nothing longer than a greeting is read before the token
            var cancel = greeting.Token;

            async ValueTask<string> ReadLineAsync()
            {
                line.SetLength(0);
                while (true)
                {
                    if (start == end)
                    {
                        (start, end) = (0, await stream.ReadAsync(buffer, cancel).ConfigureAwait(false));
                        if (end == 0) throw new EndOfStreamException();
                    }

                    var newline = Array.IndexOf(buffer, (byte)'\n', start, end - start);
                    var stop = newline < 0 ? end : newline;
                    line.Write(buffer, start, stop - start);
                    start = newline < 0 ? end : newline + 1;
                    if (line.Length > limit) throw new InvalidDataException("Cluster line too long.");
                    if (newline >= 0) return Encoding.UTF8.GetString(line.GetBuffer(), 0, (int)line.Length);
                }
            }

            if ((await ReadLineAsync().ConfigureAwait(false)).Split(' ') is not ["HELLO", var from, var token, var implementation, .. var channel]
                || !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(token), Encoding.UTF8.GetBytes(_options.Token))
                || !Name(from) // any node with the token (and the certificate): members change while the cluster runs
                || Target(channel) is not { } target)
            {
                return;
            }

            // A portable .NET node and a Rust node apply the same commands.
            if (_broker.PortableConfigured ? implementation is "rust" or "dotnet-portable" : implementation == "dotnet") _foreign.TryRemove(from, out _);
            else _foreign[from] = true;
            limit = MaxLine;
            cancel = _stop.Token;
            while (true)
            {
                var message = await RaftWire.DecodeAsync(ReadLineAsync).ConfigureAwait(false);
                // A removed node is not told that it is gone: a group stops following it, and elects another leader.
                if (target != this && message is Append or SnapshotChunk or TimeoutNow && !Members.Contains(from, StringComparer.Ordinal)) continue;
                target.Step((_, now) => target.Receive(from, message, now));
            }
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or SocketException or ObjectDisposedException
            or System.Security.Authentication.AuthenticationException or OperationCanceledException)
        {
            // the peer connects again
        }
        finally
        {
            _incoming.TryRemove(tcp, out _);
            tcp.Dispose();
        }
    }

    /// <summary>The log a connection is for: <c>g/n</c> names a partition group, <c>-/n</c> or nothing the main one.</summary>
    private ClusterNode? Target(string[] words)
    {
        if (_groups.Length == 0) return words.Length == 0 ? this : null;
        if (words.Length != 1 || words[0].Split('/') is not [var group, var count] || count != _groups.Length.ToString(CultureInfo.InvariantCulture))
        {
            Console.Error.WriteLine("cluster: refused a node with a different number of partition groups.");
            return null;
        }

        return group == "-" ? this : int.TryParse(group, NumberStyles.None, CultureInfo.InvariantCulture, out var g) && g < _groups.Length ? _groups[g] : null;
    }

    public void Dispose()
    {
        foreach (var group in _groups) group.Dispose();
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _stop.Cancel();
            _listener?.Stop();
            foreach (var tcp in _incoming.Keys) tcp.Dispose();
            foreach (var (_, waiter) in _waiting) waiter.Answer.TrySetResult(new Outcome(Lost: true));
            _waiting.Clear();
            try
            {
                SaveMarker();
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // only means that some messages are delivered again
            }

            _storage.Dispose();
        }
    }
}
