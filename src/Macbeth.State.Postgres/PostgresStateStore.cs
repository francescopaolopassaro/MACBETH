using Macbeth.Core.State;
using Npgsql;
using NpgsqlTypes;

namespace Macbeth.State.Postgres;

/// <summary>
/// PostgreSQL implementation of the state services. The Rust server uses the same tables, so the two can share one database:
/// <c>macbeth_state</c> (presence, deduplication and rate windows), <c>macbeth_shadows</c> and <c>macbeth_locks</c>. Expiry is decided by the
/// clock of the database, so servers with different clocks agree. Call <see cref="EnsureSchemaAsync"/> before use.
/// </summary>
public sealed class PostgresStateStore : IPresenceStore, IDeduplicationStore, IRateLimiter, IDeviceShadowStore, ILockStore, IAsyncDisposable
{
    /// <summary>The same statements as the Rust server. The lock stops two servers creating the tables at once.</summary>
    public const string Schema =
        """
        SELECT pg_advisory_xact_lock(4918273645);
        CREATE TABLE IF NOT EXISTS macbeth_state (
            tenant text NOT NULL, kind text NOT NULL, name text NOT NULL,
            counter bigint NOT NULL DEFAULT 0, expires_at timestamptz NOT NULL,
            PRIMARY KEY (tenant, kind, name));
        CREATE INDEX IF NOT EXISTS macbeth_state_expiry ON macbeth_state (expires_at);
        CREATE TABLE IF NOT EXISTS macbeth_shadows (
            tenant text NOT NULL, device text NOT NULL, reported text, desired text, version bigint NOT NULL,
            PRIMARY KEY (tenant, device));
        CREATE TABLE IF NOT EXISTS macbeth_locks (
            tenant text NOT NULL, name text NOT NULL, owner text NOT NULL, token bigint NOT NULL, expires_at timestamptz NOT NULL,
            PRIMARY KEY (tenant, name));
        """;

    /// <summary>About 30 years: longer times are cut to this, so they cannot overflow a timestamp.</summary>
    private const long MaxMilliseconds = 1_000_000_000_000;

    /// <summary>Expired rows are removed once every so many writes.</summary>
    private const int SweepEvery = 1000;

    private const string Until = "clock_timestamp() + @ms * interval '1 millisecond'";

    private readonly NpgsqlDataSource _source;
    private long _writes;

    public PostgresStateStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _source = NpgsqlDataSource.Create(connectionString);
    }

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(Schema, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task SetOnlineAsync(string tenantId, string deviceId, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        await RetryAsync(async () =>
        {
            await using var command = Command(
                $"INSERT INTO macbeth_state (tenant, kind, name, expires_at) VALUES (@tenant, 'presence', @name, {Until}) "
                + "ON CONFLICT (tenant, kind, name) DO UPDATE SET expires_at = excluded.expires_at",
                tenantId, deviceId, ttl);
            return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }).ConfigureAwait(false);
        await SweepAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task SetOfflineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command("DELETE FROM macbeth_state WHERE tenant = @tenant AND kind = 'presence' AND name = @name", tenantId, deviceId);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    });

    public Task<bool> IsOnlineAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command("SELECT 1 FROM macbeth_state WHERE tenant = @tenant AND kind = 'presence' AND name = @name AND expires_at > clock_timestamp()", tenantId, deviceId);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null;
    });

    public async Task<bool> TryMarkAsync(string tenantId, string key, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        var first = await RetryAsync(async () =>
        {
            await using var command = Command(
                $"INSERT INTO macbeth_state (tenant, kind, name, expires_at) VALUES (@tenant, 'dedup', @name, {Until}) "
                + "ON CONFLICT (tenant, kind, name) DO UPDATE SET expires_at = excluded.expires_at WHERE macbeth_state.expires_at <= clock_timestamp() RETURNING 1",
                tenantId, key, ttl);
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null;
        }).ConfigureAwait(false);
        await SweepAsync(cancellationToken).ConfigureAwait(false);
        return first;
    }

    public async Task<RateLimitResult> TryAcquireAsync(string tenantId, string key, long limit, TimeSpan window, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        var (count, left) = await RetryAsync(async () =>
        {
            await using var command = Command(
                $"INSERT INTO macbeth_state (tenant, kind, name, counter, expires_at) VALUES (@tenant, 'rate', @name, 1, {Until}) "
                + "ON CONFLICT (tenant, kind, name) DO UPDATE SET "
                + "counter = CASE WHEN macbeth_state.expires_at <= clock_timestamp() THEN 1 ELSE macbeth_state.counter + 1 END, "
                + "expires_at = CASE WHEN macbeth_state.expires_at <= clock_timestamp() THEN excluded.expires_at ELSE macbeth_state.expires_at END "
                + "RETURNING counter, (extract(epoch FROM expires_at - clock_timestamp()) * 1000)::bigint",
                tenantId, key, window);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            return (reader.GetInt64(0), TimeSpan.FromMilliseconds(Math.Max(0, reader.GetInt64(1))));
        }).ConfigureAwait(false);

        await SweepAsync(cancellationToken).ConfigureAwait(false);
        var allowed = count <= limit;
        return new RateLimitResult(allowed, count, limit, allowed ? TimeSpan.Zero : left);
    }

    public Task<DeviceShadow?> GetAsync(string tenantId, string deviceId, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command("SELECT reported, desired, version FROM macbeth_shadows WHERE tenant = @tenant AND device = @name", tenantId, deviceId);
        return await ShadowAsync(command, deviceId, cancellationToken).ConfigureAwait(false);
    });

    public Task<DeviceShadow> UpdateReportedAsync(string tenantId, string deviceId, string reportedJson, CancellationToken cancellationToken = default) =>
        UpdateShadowAsync("reported", tenantId, deviceId, reportedJson, cancellationToken);

    public Task<DeviceShadow> UpdateDesiredAsync(string tenantId, string deviceId, string desiredJson, CancellationToken cancellationToken = default) =>
        UpdateShadowAsync("desired", tenantId, deviceId, desiredJson, cancellationToken);

    private Task<DeviceShadow> UpdateShadowAsync(string side, string tenantId, string deviceId, string document, CancellationToken cancellationToken) => RetryAsync(async () =>
    {
        // `side` is one of the two column names above, never something a caller sends.
        await using var command = Command(
            $"INSERT INTO macbeth_shadows (tenant, device, {side}, version) VALUES (@tenant, @name, @document, 1) "
            + $"ON CONFLICT (tenant, device) DO UPDATE SET {side} = excluded.{side}, version = macbeth_shadows.version + 1 "
            + "RETURNING reported, desired, version",
            tenantId, deviceId);
        command.Parameters.Add(new NpgsqlParameter("document", NpgsqlDbType.Text) { Value = document });
        return (await ShadowAsync(command, deviceId, cancellationToken).ConfigureAwait(false))!;
    });

    private static async Task<DeviceShadow?> ShadowAsync(NpgsqlCommand command, string deviceId, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new DeviceShadow(
            deviceId,
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.GetInt64(2));
    }

    // A released or expired row stays: it holds the last token.
    public Task<long?> TryLockAsync(string tenantId, string name, string owner, TimeSpan ttl, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command(
            $"INSERT INTO macbeth_locks AS l (tenant, name, owner, token, expires_at) VALUES (@tenant, @name, @owner, 1, {Until}) "
            + "ON CONFLICT (tenant, name) DO UPDATE SET "
            + "token = CASE WHEN l.expires_at <= clock_timestamp() THEN l.token + 1 ELSE l.token END, "
            + "owner = excluded.owner, expires_at = excluded.expires_at "
            + "WHERE l.expires_at <= clock_timestamp() OR l.owner = excluded.owner RETURNING token",
            tenantId, name, ttl);
        command.Parameters.AddWithValue("owner", owner);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
    });

    public Task<bool> UnlockAsync(string tenantId, string name, string owner, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command(
            "UPDATE macbeth_locks SET expires_at = clock_timestamp() WHERE tenant = @tenant AND name = @name AND owner = @owner AND expires_at > clock_timestamp()",
            tenantId, name);
        command.Parameters.AddWithValue("owner", owner);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1;
    });

    public Task<LockInfo?> GetLockAsync(string tenantId, string name, CancellationToken cancellationToken = default) => RetryAsync(async () =>
    {
        await using var command = Command("SELECT owner, token FROM macbeth_locks WHERE tenant = @tenant AND name = @name AND expires_at > clock_timestamp()", tenantId, name);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? new LockInfo(reader.GetString(0), reader.GetInt64(1)) : null;
    });

    /// <summary>
    /// After the database closed the connections (a restart, a failover) the pool still holds the dead ones: throw
    /// them away and try once more. In the rare case where the connection broke after the change was made, a rate
    /// window counts that call twice.
    /// </summary>
    private async Task<T> RetryAsync<T>(Func<Task<T>> work)
    {
        try
        {
            return await work().ConfigureAwait(false);
        }
        catch (NpgsqlException e) when (e.IsTransient || e is PostgresException { SqlState: PostgresErrorCodes.AdminShutdown })
        {
            _source.Clear();
            return await work().ConfigureAwait(false);
        }
    }

    private NpgsqlCommand Command(string sql, string tenantId, string name, TimeSpan? ttl = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var command = _source.CreateCommand(sql);
        command.Parameters.AddWithValue("tenant", tenantId);
        command.Parameters.AddWithValue("name", name);
        if (ttl is { } time)
        {
            command.Parameters.AddWithValue("ms", Math.Clamp((long)time.TotalMilliseconds, 1, MaxMilliseconds));
        }

        return command;
    }

    private async Task SweepAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Increment(ref _writes) % SweepEvery != 0)
        {
            return;
        }

        await using var command = _source.CreateCommand("DELETE FROM macbeth_state WHERE expires_at <= clock_timestamp()");
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => _source.DisposeAsync();
}
