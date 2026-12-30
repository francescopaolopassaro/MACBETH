using Macbeth.Core.Security;
using Macbeth.Orchestra.Persistence;
using Macbeth.Orchestra.Secrets;
using StackExchange.Redis;

namespace Macbeth.Orchestra.Setup;

/// <summary>
/// Interactive first-run wizard (<c>Macbeth.Server --setup</c>): choose the database, test the connection,
/// apply the EF Core migrations, create the first admin key and save the setup file.
/// Input and output are injected so the wizard can be scripted and tested.
/// </summary>
public static class SetupWizard
{
    public static async Task<SetupFile> RunAsync(TextReader input, TextWriter output, string dataDirectory, CancellationToken cancellationToken = default)
    {
        await output.WriteLineAsync("MACBETH setup");
        await output.WriteLineAsync("  1) memory    development only, data is lost on restart");
        await output.WriteLineAsync("  2) postgres  state and secrets in PostgreSQL, recommended for production");
        await output.WriteLineAsync("  3) redis     state and secrets in Redis");

        var choice = await AskAsync(input, output, "Choose the database [1-3]", "2");
        var provider = choice switch
        {
            "1" => SecretStoreFactory.Memory,
            "2" => SecretStoreFactory.Postgres,
            "3" => SecretStoreFactory.Redis,
            _ => throw new InvalidOperationException($"'{choice}' is not a valid choice."),
        };

        var connectionString = string.Empty;
        if (provider != SecretStoreFactory.Memory)
        {
            var prompt = provider == SecretStoreFactory.Postgres ? "PostgreSQL connection string" : "Redis connection string";
            connectionString = await AskAsync(input, output, prompt, null);
            await output.WriteLineAsync("Testing the connection and applying migrations...");
            await TestAndMigrateAsync(provider, connectionString, cancellationToken);
            await output.WriteLineAsync("Connection OK.");
        }

        using var protector = SetupStore.LoadMasterKey(dataDirectory, create: true);

        var adminKeys = new ApiKeyStore();
        var adminKey = adminKeys.Create(ApiRole.Admin);
        await output.WriteLineAsync($"Admin API key (shown once, store it now): {adminKey}");

        var setup = new SetupFile(
            provider,
            connectionString.Length == 0 ? string.Empty : protector.Protect(connectionString),
            ApiKeyStore.HashKey(adminKey),
            DateTimeOffset.UtcNow);
        SetupStore.Save(dataDirectory, setup);

        await output.WriteLineAsync($"Setup saved to {Path.Combine(dataDirectory, SetupStore.FileName)}. Master key: {SetupStore.MasterKeyEnvironmentVariable} or {SetupStore.MasterKeyFileName}.");
        return setup;
    }

    private static async Task TestAndMigrateAsync(string provider, string connectionString, CancellationToken cancellationToken)
    {
        if (provider == SecretStoreFactory.Postgres)
        {
            await new PostgresSecretStore(connectionString).MigrateAsync(cancellationToken);
            return;
        }

        using var multiplexer = await ConnectionMultiplexer.ConnectAsync(connectionString);
        await multiplexer.GetDatabase().PingAsync();
    }

    private static async Task<string> AskAsync(TextReader input, TextWriter output, string prompt, string? defaultValue)
    {
        await output.WriteAsync(defaultValue is null ? $"{prompt}: " : $"{prompt} [{defaultValue}]: ");
        var answer = (await input.ReadLineAsync())?.Trim();
        if (string.IsNullOrEmpty(answer))
        {
            return defaultValue ?? throw new InvalidOperationException($"{prompt} is required.");
        }

        return answer;
    }
}
