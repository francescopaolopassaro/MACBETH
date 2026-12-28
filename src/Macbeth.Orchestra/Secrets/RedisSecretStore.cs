using StackExchange.Redis;

namespace Macbeth.Orchestra.Secrets;

/// <summary>Redis store. Keys: <c>macbeth:secrets:{name}</c>. Names are listed with SCAN, never KEYS.</summary>
public sealed class RedisSecretStore(IConnectionMultiplexer multiplexer) : ISecretStore
{
    private const string Prefix = "macbeth:secrets:";

    private IDatabase Db => multiplexer.GetDatabase();

    public Task SetAsync(string name, string value, CancellationToken cancellationToken = default) =>
        Db.StringSetAsync(Prefix + name, value);

    public async Task<string?> GetAsync(string name, CancellationToken cancellationToken = default)
    {
        var value = await Db.StringGetAsync(Prefix + name).ConfigureAwait(false);
        return value.HasValue ? value.ToString() : null;
    }

    public Task<bool> DeleteAsync(string name, CancellationToken cancellationToken = default) =>
        Db.KeyDeleteAsync(Prefix + name);

    public Task<IReadOnlyList<string>> ListNamesAsync(CancellationToken cancellationToken = default)
    {
        var server = multiplexer.GetServers().First(s => !s.IsReplica);
        var names = server.Keys(database: Db.Database, pattern: Prefix + "*")
            .Select(k => k.ToString()[Prefix.Length..])
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();
        return Task.FromResult<IReadOnlyList<string>>(names);
    }
}
