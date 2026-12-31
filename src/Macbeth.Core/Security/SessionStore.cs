using System.Collections.Concurrent;
using System.Security.Cryptography;

namespace Macbeth.Core.Security;

public sealed record SessionInfo(string User, ApiRole Role, DateTimeOffset ExpiresUtc);

/// <summary>Where sessions are kept when they must outlive the process, by the hash of their token.</summary>
public interface ISessionBackend
{
    Task SetAsync(string tokenHash, SessionInfo session, CancellationToken cancellationToken = default);

    Task<SessionInfo?> GetAsync(string tokenHash, CancellationToken cancellationToken = default);

    Task DeleteAsync(string tokenHash, CancellationToken cancellationToken = default);
}

/// <summary>
/// Login sessions for the Orchestra UI. Tokens are random and only their SHA-256 hash is kept. Sessions expire after
/// <see cref="Lifetime"/>. Without a <paramref name="backend"/> they are in memory and are lost on restart; with one,
/// the backend alone says which sessions exist (use the Async methods), so a logout holds for every server on it.
/// </summary>
public sealed class SessionStore(ISessionBackend? backend)
{
    public SessionStore() : this(null)
    {
    }

    public static readonly TimeSpan Lifetime = TimeSpan.FromHours(8);

    private readonly ConcurrentDictionary<string, SessionInfo> _sessions = new(StringComparer.Ordinal);

    public string Create(string user, ApiRole role)
    {
        var (token, session) = New(user, role);
        _sessions[ApiKeyStore.HashKey(token)] = session;
        return token;
    }

    public async Task<string> CreateAsync(string user, ApiRole role, CancellationToken cancellationToken = default)
    {
        if (backend is null) return Create(user, role);
        var (token, session) = New(user, role);
        await backend.SetAsync(ApiKeyStore.HashKey(token), session, cancellationToken);
        return token;
    }

    /// <summary>A session in memory. With a backend, use <see cref="ValidateAsync"/>.</summary>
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

    public async Task<SessionInfo?> ValidateAsync(string? token, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(token)) return null;
        if (backend is null) return TryValidate(token, out var session) ? session : null;
        var found = await backend.GetAsync(ApiKeyStore.HashKey(token), cancellationToken);
        return found is not null && found.ExpiresUtc >= DateTimeOffset.UtcNow ? found : null;
    }

    public void Revoke(string? token)
    {
        if (!string.IsNullOrWhiteSpace(token))
        {
            _sessions.TryRemove(ApiKeyStore.HashKey(token), out _);
        }
    }

    public async Task RevokeAsync(string? token, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(token)) return;
        Revoke(token);
        if (backend is not null) await backend.DeleteAsync(ApiKeyStore.HashKey(token), cancellationToken);
    }

    private static (string Token, SessionInfo Session) New(string user, ApiRole role)
    {
        var token = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)).Replace('+', '-').Replace('/', '_').TrimEnd('=');
        return (token, new SessionInfo(user, role, DateTimeOffset.UtcNow.Add(Lifetime)));
    }
}
