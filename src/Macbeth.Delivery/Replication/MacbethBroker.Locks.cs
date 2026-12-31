using System.Globalization;
using System.Text;
using Macbeth.Core.State;

namespace Macbeth.Delivery;

public sealed partial class MacbethBroker
{
    // Distributed locks of a cluster: part of the replicated state, so every node has the same. The time is the one
    // the leader wrote into the entry.
    private readonly Dictionary<(string Tenant, string Name), (string Owner, long Token, long Until)> _clusterLocks = [];
    private long _lockCounter;
    private const int MaxClusterLocks = 100_000;

    /// <summary>Applies <c>lock at tenant name owner ttlMs</c> or <c>unlock at tenant name owner</c> (texts in Base64).</summary>
    private long ApplyLock(string[] w)
    {
        static string Text(string b64) => Encoding.UTF8.GetString(Convert.FromBase64String(b64));
        var at = long.Parse(w[1], CultureInfo.InvariantCulture);
        var key = (Text(w[2]), Text(w[3]));
        var owner = Text(w[4]);
        lock (_clusterLocks)
        {
            var held = _clusterLocks.TryGetValue(key, out var current) && current.Until > at;
            if (w[0] == "unlock")
            {
                if (!held || current.Owner != owner) return 0;
                _clusterLocks.Remove(key);
                return 1;
            }

            if (held && current.Owner != owner) return 0;
            if (!held && _clusterLocks.Count >= 1024)
            {
                foreach (var old in _clusterLocks.Where(l => l.Value.Until <= at).Select(l => l.Key).ToList()) _clusterLocks.Remove(old);
                if (_clusterLocks.Count >= MaxClusterLocks) return 0;
            }

            var token = held ? current.Token : _lockCounter = Math.Max(_lockCounter + 1, at);
            var ttl = long.Parse(w[5], CultureInfo.InvariantCulture);
            _clusterLocks[key] = (owner, token, at + Math.Min(ttl, long.MaxValue - at));
            return token;
        }
    }

    private long ProposeLock(string verb, string tenant, string name, string owner, long? ttlMs)
    {
        static string B(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));
        var words = string.Create(CultureInfo.InvariantCulture,
            $"{verb} {DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()} {B(tenant)} {B(name)} {B(owner)}{(ttlMs is { } t ? " " + t.ToString(CultureInfo.InvariantCulture) : "")}");
        // Portable nodes write what Rust nodes read too.
        return Portable ? (long)Propose<object>("AQ", words) : Replicate<long>("locks", words);
    }

    private LockInfo? ClusterLockHolder(string tenant, string name)
    {
        Cluster!.RequireLeader();
        lock (_clusterLocks)
        {
            return _clusterLocks.TryGetValue((tenant, name), out var current) && current.Until > DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
                ? new LockInfo(current.Owner, current.Token)
                : null;
        }
    }

    private void ExportLocks(List<string> lines)
    {
        static string B(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));
        lock (_clusterLocks)
        {
            if (_lockCounter == 0) return;
            lines.Add(string.Create(CultureInfo.InvariantCulture, $"KL {_lockCounter}"));
            foreach (var ((tenant, name), (owner, token, until)) in _clusterLocks.OrderBy(l => l.Key.Tenant, StringComparer.Ordinal).ThenBy(l => l.Key.Name, StringComparer.Ordinal))
            {
                lines.Add(string.Create(CultureInfo.InvariantCulture, $"KH {B(tenant)} {B(name)} {B(owner)} {token} {until}"));
            }
        }
    }

    private void ImportLock(string[] f)
    {
        static string Text(string b64) => Encoding.UTF8.GetString(Convert.FromBase64String(b64));
        lock (_clusterLocks)
        {
            if (f[0] == "KL") _lockCounter = long.Parse(f[1], CultureInfo.InvariantCulture);
            else _clusterLocks[(Text(f[1]), Text(f[2]))] = (Text(f[3]), long.Parse(f[4], CultureInfo.InvariantCulture), long.Parse(f[5], CultureInfo.InvariantCulture));
        }
    }

    /// <summary>The locks of a clustered broker, kept in the replicated log. Only the leader answers.</summary>
    public ILockStore ClusterLocks => _clusterLockStore ??= Cluster is null
        ? throw new InvalidOperationException("The broker is not clustered.")
        : new ReplicatedLockStore(this);

    private ReplicatedLockStore? _clusterLockStore;

    private sealed class ReplicatedLockStore(MacbethBroker broker) : ILockStore
    {
        public Task<long?> TryLockAsync(string tenantId, string name, string owner, TimeSpan ttl, CancellationToken cancellationToken = default) =>
            Task.FromResult(broker.ProposeLock("lock", tenantId, name, owner, (long)ttl.TotalMilliseconds) is var token && token > 0 ? token : (long?)null);

        public Task<bool> UnlockAsync(string tenantId, string name, string owner, CancellationToken cancellationToken = default) =>
            Task.FromResult(broker.ProposeLock("unlock", tenantId, name, owner, null) == 1);

        public Task<LockInfo?> GetLockAsync(string tenantId, string name, CancellationToken cancellationToken = default) =>
            Task.FromResult(broker.ClusterLockHolder(tenantId, name));
    }
}
