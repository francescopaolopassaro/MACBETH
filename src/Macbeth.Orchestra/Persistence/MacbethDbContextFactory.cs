using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Macbeth.Orchestra.Persistence;

/// <summary>Design-time factory used only by the EF Core tools (dotnet ef migrations ...). Runtime uses the configured connection.</summary>
public sealed class MacbethDbContextFactory : IDesignTimeDbContextFactory<MacbethDbContext>
{
    public MacbethDbContext CreateDbContext(string[] args)
    {
        var options = new DbContextOptionsBuilder<MacbethDbContext>()
            .UseNpgsql("Host=localhost;Database=macbeth;Username=macbeth;Password=change-me")
            .Options;
        return new MacbethDbContext(options);
    }
}
