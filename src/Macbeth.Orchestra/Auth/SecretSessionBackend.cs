using System.Text.Json;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;

namespace Macbeth.Orchestra.Auth;

/// <summary>
/// Sessions kept, encrypted, in the secret store: with a database they survive a restart and are known to every server
/// on it, .NET or Rust. Only the hash of a token is in a name. They are not listed among the secrets.
/// </summary>
public sealed class SecretSessionBackend(ISecretStore secrets) : ISessionBackend
{
    public const string StorePrefix = "orchestra.session.";

    private sealed record Stored(string User, string Role, long Expires);

    private int _writes;

    public async Task SetAsync(string tokenHash, SessionInfo session, CancellationToken cancellationToken = default)
    {
        var stored = new Stored(session.User, session.Role.ToString(), session.ExpiresUtc.ToUnixTimeMilliseconds());
        await secrets.SetAsync(StorePrefix + tokenHash, JsonSerializer.Serialize(stored), cancellationToken);
        // Now and then, the sessions that have ended are taken out of the database.
        if (Interlocked.Increment(ref _writes) % 100 != 0) return;
        foreach (var name in (await secrets.ListNamesAsync(cancellationToken)).Where(n => n.StartsWith(StorePrefix, StringComparison.Ordinal)).ToList())
        {
            if (await GetAsync(name[StorePrefix.Length..], cancellationToken) is not { } found || found.ExpiresUtc < DateTimeOffset.UtcNow)
            {
                await secrets.DeleteAsync(name, cancellationToken);
            }
        }
    }

    public async Task<SessionInfo?> GetAsync(string tokenHash, CancellationToken cancellationToken = default)
    {
        var json = await secrets.GetAsync(StorePrefix + tokenHash, cancellationToken);
        var stored = json is null ? null : JsonSerializer.Deserialize<Stored>(json);
        return stored is null ? null : new SessionInfo(stored.User, Enum.Parse<ApiRole>(stored.Role), DateTimeOffset.FromUnixTimeMilliseconds(stored.Expires));
    }

    public Task DeleteAsync(string tokenHash, CancellationToken cancellationToken = default) =>
        secrets.DeleteAsync(StorePrefix + tokenHash, cancellationToken);
}
