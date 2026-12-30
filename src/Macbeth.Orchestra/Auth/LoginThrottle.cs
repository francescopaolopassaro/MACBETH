namespace Macbeth.Orchestra.Auth;

/// <summary>
/// Slows down guessing of passwords: after 5 wrong ones for a user from one address, or 100 from one address for any
/// users, further attempts are refused for 15 minutes. It counts per address, so that somebody else cannot lock the
/// account out from their machine. In the memory of this server.
/// </summary>
public sealed class LoginThrottle(TimeProvider? time = null)
{
    private const int PerUser = 5;
    private const int PerAddress = 100;

    /// <summary>Attempts being checked at once: above this, a burst could guess more than the limit.</summary>
    private const int AtOnce = 20;

    private const int MaxEntries = 10_000;
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(15);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Dictionary<(string Address, string? User), (int Failed, int Pending, DateTimeOffset Until)> _entries = [];
    private readonly object _gate = new();

    /// <summary>False when the attempt must be refused. When true, call <see cref="Done"/> with its outcome.</summary>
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
