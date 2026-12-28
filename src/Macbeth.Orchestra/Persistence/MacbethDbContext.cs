using Microsoft.EntityFrameworkCore;

namespace Macbeth.Orchestra.Persistence;

/// <summary>A named secret. <see cref="Value"/> is always ciphertext (AES-GCM), never plaintext.</summary>
public sealed class SecretEntity
{
    public string Name { get; set; } = string.Empty;

    public string Value { get; set; } = string.Empty;

    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>
/// Orchestra database, code-first. The schema is defined by the entity model and evolves through migrations
/// in <c>Persistence/Migrations</c>: add a change with <c>dotnet ef migrations add &lt;Name&gt;</c>.
/// </summary>
public sealed class MacbethDbContext(DbContextOptions<MacbethDbContext> options) : DbContext(options)
{
    public DbSet<SecretEntity> Secrets => Set<SecretEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<SecretEntity>(entity =>
        {
            entity.ToTable("macbeth_secrets");
            entity.HasKey(e => e.Name);
            entity.Property(e => e.Name).HasMaxLength(128);
            entity.Property(e => e.Value).IsRequired();
            entity.Property(e => e.UpdatedAt).HasColumnType("timestamp with time zone");
        });
    }
}
