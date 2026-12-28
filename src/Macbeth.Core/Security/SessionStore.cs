using System.Collections.Concurrent;
using System.Security.Cryptography;

namespace Macbeth.Core.Security;

public sealed record SessionInfo(string User, ApiRole Role, DateTimeOffset ExpiresUtc);

/// <summary>
/// Login sessions for the Orchestra UI. Tokens are random and only their SHA-256 hash is kept in memory.
/// Sessions expire after <see cref="Lifetime"/> and are lost on restart (users must log in again).
/// </summary>
public sealed class SessionStore
{
    public static readonly TimeSpan Lifetime = TimeSpan.FromHours(8);

    private readonly ConcurrentDictionary<string, SessionInfo> _sessions = new(StringComparer.Ordinal);

    public string Create(string user, ApiRole role)
    {
        var token = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)).Replace('+', '-').Replace('/', '_').TrimEnd('=');
        _sessions[ApiKeyStore.HashKey(token)] = new SessionInfo(user, role, DateTimeOffset.UtcNow.Add(Lifetime));
        return token;
    }

    public bool TryValidate(string? token, out SessionInfo session)
    {
        session = default!;
        if (string.IsNullOrWhiteSpace(token) || !_sessions.TryGetValue(ApiKeyStore.HashKey(token), out var found))
        {
            return false;
        }

        if (found.ExpiresUtc < DateTimeOffset.UtcNow)
        {
            _sessions.TryRemove(ApiKeyStore.HashKey(token), out _);
            return false;
        }

        session = found;
        return true;
    }

    public void Revoke(string? token)
    {
        if (!string.IsNullOrWhiteSpace(token))
        {
            _sessions.TryRemove(ApiKeyStore.HashKey(token), out _);
        }
    }
}
