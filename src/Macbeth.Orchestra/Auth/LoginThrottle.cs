using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Macbeth.Orchestra.Secrets;

namespace Macbeth.Orchestra.Auth;

/// <summary>
/// Slows down guessing of passwords: after 5 wrong ones for a user from one address, or 100 from one address for any
/// users, further attempts are refused for 15 minutes. It counts per address, so that somebody else cannot lock the
/// account out from their machine. The wrong ones are also written in <paramref name="store"/>: in a database they hold
/// across restarts and for every server that shares it (in memory they are those of this run). Two servers counting
/// the same pair at the same instant can write one mistake instead of two.
/// </summary>
public sealed class LoginThrottle(TimeProvider? time = null, ISecretStore? store = null)
{
    /// <summary>Where the counters are kept, as in the Rust server. They are not listed among the secrets.</summary>
    public const string StorePrefix = "orchestra.lockout.";

    /// <summary>Counts in memory only.</summary>
    public LoginThrottle(TimeProvider? time) : this(time, null)
    {
    }

    private sealed record Stored(int Failed, long Until);

    private readonly SemaphoreSlim _writing = new(1, 1);
    private int _writes;

    private const int PerUser = 5;
    private const int PerAddress = 100;

    /// <summary>Attempts being checked at once: above this, a burst could guess more than the limit.</summary>
    private const int AtOnce = 20;

    private const int MaxEntries = 10_000;
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(15);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Dictionary<(string Address, string? User), (int Failed, int Pending, DateTimeOffset Until)> _entries = [];
    private readonly object _gate = new();

    /// <summary>False when the attempt must be refused. When true, call <see cref="DoneAsync"/> with its outcome.</summary>
    public async Task<bool> TryBeginAsync(string address, string user, CancellationToken cancellationToken = default)
    {
        if (store is not null)
        {
            foreach (var (key, limit) in Keys(address, user))
            {
                if (await ReadAsync(Name(key), cancellationToken) is { } stored && stored.Failed >= limit)
                {
                    return false;
                }
            }
        }

        return TryBegin(address, user);
    }

    public async Task DoneAsync(string address, string user, bool succeeded, CancellationToken cancellationToken = default)
    {
        Done(address, user, succeeded);
        if (store is null)
        {
            return;
        }

        await _writing.WaitAsync(cancellationToken);
        try
        {
            foreach (var (key, _) in Keys(address, user))
            {
                var name = Name(key);
                if (!succeeded)
                {
                    var failed = (await ReadAsync(name, cancellationToken))?.Failed ?? 0;
                    var stored = new Stored(failed + 1, (_time.GetUtcNow() + Window).ToUnixTimeMilliseconds());
                    await store.SetAsync(name, JsonSerializer.Serialize(stored), cancellationToken);
                }
                else if (key.User is not null)
                {
                    await store.DeleteAsync(name, cancellationToken);
                }
            }

            // Now and then, the counters that no longer count are taken out of the database.
            if (!succeeded && ++_writes % 100 == 0)
            {
                foreach (var name in (await store.ListNamesAsync(cancellationToken)).Where(n => n.StartsWith(StorePrefix, StringComparison.Ordinal)).ToList())
                {
                    if (await ReadAsync(name, cancellationToken) is null)
                    {
                        await store.DeleteAsync(name, cancellationToken);
                    }
                }
            }
        }
        finally
        {
            _writing.Release();
        }
    }

    /// <summary>The counter still in force under this name, or null.</summary>
    private async Task<Stored?> ReadAsync(string name, CancellationToken cancellationToken)
    {
        var json = await store!.GetAsync(name, cancellationToken);
        var stored = json is null ? null : JsonSerializer.Deserialize<Stored>(json);
        return stored is not null && stored.Until > _time.GetUtcNow().ToUnixTimeMilliseconds() ? stored : null;
    }

    private static string Name((string Address, string? User) key) =>
        StorePrefix + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key.Address + "\n" + key.User)));

    /// <summary>As <see cref="TryBeginAsync"/>, with what this process has counted only.</summary>
    public bool TryBegin(string address, string user)
    {
        lock (_gate)
        {
            var now = _time.GetUtcNow();
            foreach (var (key, limit) in Keys(address, user))
            {
                if (_entries.TryGetValue(key, out var entry) && entry.Until > now && (entry.Failed >= limit || entry.Failed + entry.Pending >= Math.Max(limit, AtOnce)))
                {
                    return false;
                }
            }

            if (_entries.Count >= MaxEntries)
            {
                foreach (var old in _entries.Where(e => e.Value.Until <= now).Select(e => e.Key).ToList())
                {
                    _entries.Remove(old);
                }
            }

            foreach (var (key, _) in Keys(address, user))
            {
                var known = _entries.TryGetValue(key, out var entry) && entry.Until > now;
                if (known || _entries.Count < MaxEntries)
                {
                    _entries[key] = known ? entry with { Pending = entry.Pending + 1 } : (0, 1, now + Window);
                }
            }

            return true;
        }
    }

    /// <summary>As <see cref="DoneAsync"/>, without writing in the store.</summary>
    public void Done(string address, string user, bool succeeded)
    {
        lock (_gate)
        {
            foreach (var (key, _) in Keys(address, user))
            {
                if (!_entries.TryGetValue(key, out var entry))
                {
                    continue;
                }

                if (!succeeded)
                {
                    _entries[key] = (entry.Failed + 1, Math.Max(0, entry.Pending - 1), _time.GetUtcNow() + Window);
                }
                else if (key.User is not null)
                {
                    // The right password forgives the mistakes of this user, not those of the address.
                    _entries.Remove(key);
                }
                else
                {
                    _entries[key] = entry with { Pending = Math.Max(0, entry.Pending - 1) };
                }
            }
        }
    }

    private static ((string Address, string? User) Key, int Limit)[] Keys(string address, string user) =>
        [((address, user.ToUpperInvariant()), PerUser), ((address, null), PerAddress)];
}
