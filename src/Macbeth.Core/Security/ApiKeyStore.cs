using System.Security.Cryptography;
using System.Text;

namespace Macbeth.Core.Security;

public enum ApiRole
{
    /// <summary>GET endpoints only.</summary>
    Reader,

    /// <summary>All endpoints, including ACL changes, definitions and maintenance.</summary>
    Admin,
}

/// <summary>
/// API keys for the Orchestra admin panel. Only SHA-256 hashes of the keys are kept in memory,
/// so a memory dump does not reveal usable keys. A key is shown once, at creation.
/// </summary>
public sealed class ApiKeyStore
{
    private readonly Dictionary<string, ApiRole> _roles = new(StringComparer.Ordinal);
    private readonly object _gate = new();

    /// <summary>Creates a key and returns its plaintext value. This is the only time it is available.</summary>
    public string Create(ApiRole role)
    {
        var key = "mbk_" + Convert.ToBase64String(RandomNumberGenerator.GetBytes(32))
            .Replace('+', '-').Replace('/', '_').TrimEnd('=');
        lock (_gate)
        {
            _roles[HashKey(key)] = role;
        }

        return key;
    }

    /// <summary>Registers a key that already exists (for example from configuration), storing only its hash.</summary>
    public void Register(string key, ApiRole role)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        lock (_gate)
        {
            _roles[HashKey(key)] = role;
        }
    }

    /// <summary>Registers an already-computed key hash (see <see cref="HashKey"/>), for keys persisted by the setup wizard.</summary>
    public void RegisterHash(string hash, ApiRole role)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hash);
        lock (_gate)
        {
            _roles[hash] = role;
        }
    }

    public bool TryValidate(string? key, out ApiRole role)
    {
        role = default;
        if (string.IsNullOrWhiteSpace(key))
        {
            return false;
        }

        lock (_gate)
        {
            return _roles.TryGetValue(HashKey(key), out role);
        }
    }

    public bool Revoke(string key)
    {
        lock (_gate)
        {
            return _roles.Remove(HashKey(key));
        }
    }

    public static string HashKey(string key) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)));
}
