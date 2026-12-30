using Macbeth.Orchestra.Persistence;
using Microsoft.EntityFrameworkCore;

namespace Macbeth.Orchestra.Secrets;

/// <summary>
/// PostgreSQL store built on EF Core. The schema is owned by migrations: call <see cref="MigrateAsync"/>
/// (the setup wizard and the server startup do) instead of writing SQL by hand.
/// </summary>
public sealed class PostgresSecretStore(string connectionString) : ISecretStore
{
    private MacbethDbContext CreateContext()
    {
        var options = new DbContextOptionsBuilder<MacbethDbContext>().UseNpgsql(connectionString, o => o.EnableRetryOnFailure(3, TimeSpan.FromSeconds(1), [Npgsql.PostgresErrorCodes.AdminShutdown]))
            .Options;
        return new MacbethDbContext(options);
    }

    /// <summary>Applies all pending code-first migrations.</summary>
    public async Task MigrateAsync(CancellationToken cancellationToken = default)
    {
        await using var db = CreateContext();
        await db.Database.MigrateAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task SetAsync(string name, string value, CancellationToken cancellationToken = default)
    {
        await using var db = CreateContext();
        var entity = await db.Secrets.FindAsync([name], cancellationToken).ConfigureAwait(false);
        if (entity is null)
        {
            db.Secrets.Add(new SecretEntity { Name = name, Value = value, UpdatedAt = DateTimeOffset.UtcNow });
        }
        else
        {
            entity.Value = value;
            entity.UpdatedAt = DateTimeOffset.UtcNow;
        }

        await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<string?> GetAsync(string name, CancellationToken cancellationToken = default)
    {
        await using var db = CreateContext();
        var entity = await db.Secrets.AsNoTracking().FirstOrDefaultAsync(s => s.Name == name, cancellationToken).ConfigureAwait(false);
        return entity?.Value;
    }

    public async Task<bool> DeleteAsync(string name, CancellationToken cancellationToken = default)
    {
        await using var db = CreateContext();
        return await db.Secrets.Where(s => s.Name == name).ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false) > 0;
    }

    public async Task<IReadOnlyList<string>> ListNamesAsync(CancellationToken cancellationToken = default)
    {
        await using var db = CreateContext();
        return await db.Secrets.AsNoTracking().OrderBy(s => s.Name).Select(s => s.Name).ToListAsync(cancellationToken).ConfigureAwait(false);
    }
}
