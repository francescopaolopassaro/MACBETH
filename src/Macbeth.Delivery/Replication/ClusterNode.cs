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

    public long SnapshotLogBytes { get; init; } = 256 * 1024 * 1024;

    /// <summary>This node is being added to a running cluster: it has no vote until the leader admits it.</summary>
    public bool Join { get; init; }

    public TimeSpan CommitTimeout { get; init; } = TimeSpan.FromSeconds(5);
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
    private readonly TcpListener _listener;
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
    private long _delivered; // entries up to here were applied by an earlier run: their messages were announced then
    private long _saved; // _delivered is saved from time to time, not at every commit: that would slow every publish down
    private long _savedAt;
    private readonly ConcurrentDictionary<TcpClient, bool> _incoming = new();
    private readonly System.Diagnostics.Stopwatch _clock = System.Diagnostics.Stopwatch.StartNew();
    private bool _disposed;

    private ClusterNode(MacbethBroker broker, ClusterOptions options)
    {
        _broker = broker;
        _options = options;
        var colon = options.Listen.LastIndexOf(':');
        _listener = new TcpListener(IPAddress.Parse(options.Listen[..colon]), int.Parse(options.Listen[(colon + 1)..], CultureInfo.InvariantCulture));
        _listener.Start();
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

        _raft = new RaftNode(options.NodeId, options.Peers.Keys, _storage, 0);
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

        var node = new ClusterNode(broker, options);
        broker.Cluster = node;
        lock (node._gate)
        {
            foreach (var (id, address) in options.Peers) node.Link(id, address);
            node.LearnAddresses();
            node.Apply();
        }

        _ = Task.Run(node.AcceptLoopAsync);
        _ = Task.Run(node.TickLoopAsync);
        return node;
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

    /// <summary>True when some node of the cluster is not a .NET node: queues and streams would not mean the same on it.</summary>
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
            $"{e.DeliveryQos} {e.TimestampMs} {B(e.Topic)} {(e.Key is null ? "-" : "=" + B(e.Key))} {Convert.ToBase64String(e.Payload.Span)}");
    }

    private static MessageEnvelope Decode(string[] f)
    {
        static string Text(string base64) => Encoding.UTF8.GetString(Convert.FromBase64String(base64));
        if (f.Length != 5) throw new InvalidDataException("Bad cluster entry.");
        return new MessageEnvelope(Text(f[2]), Convert.FromBase64String(f[4]), long.Parse(f[1], CultureInfo.InvariantCulture), f[3] == "-" ? null : Text(f[3][1..]))
        {
            DeliveryQos = byte.Parse(f[0], CultureInfo.InvariantCulture),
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
            if (_storage.SizeBytes > _options.SnapshotLogBytes) _storage.Compact(applied);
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
            _trimmed |= f[0] == "LT"; // a snapshot follows, so that the files can go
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
                _ = Task.Run(Dispose);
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

            await stream.WriteAsync(Encoding.UTF8.GetBytes($"HELLO {_options.NodeId} {_options.Token} dotnet\n"), timeout.Token).ConfigureAwait(false);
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
                var tcp = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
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

            if ((await ReadLineAsync().ConfigureAwait(false)).Split(' ') is not ["HELLO", var from, var token, var implementation]
                || !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(token), Encoding.UTF8.GetBytes(_options.Token))
                || !Name(from)) // any node with the token (and the certificate): members change while the cluster runs
            {
                return;
            }

            if (implementation == "dotnet") _foreign.TryRemove(from, out _);
            else _foreign[from] = true;
            limit = MaxLine;
            cancel = _stop.Token;
            while (true)
            {
                var message = await RaftWire.DecodeAsync(ReadLineAsync).ConfigureAwait(false);
                Step((_, now) => Receive(from, message, now));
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

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _stop.Cancel();
            _listener.Stop();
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
