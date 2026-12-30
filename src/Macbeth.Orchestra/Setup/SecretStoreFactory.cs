using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;
using StackExchange.Redis;

namespace Macbeth.Orchestra.Setup;

/// <summary>Builds the secret store for the database chosen in the setup wizard. Every store is wrapped in <see cref="EncryptedSecretStore"/>.</summary>
public static class SecretStoreFactory
{
    public const string Memory = "memory";
    public const string Postgres = "postgres";
    public const string Redis = "redis";

    /// <summary>The store of the database chosen at setup, encrypted; in memory when there is no setup.</summary>
    public static ISecretStore ForSetup(string provider, string connectionString, Func<AesGcmProtector> masterKey) =>
        provider == Memory ? new InMemorySecretStore() : Create(provider, connectionString, masterKey());

    public static ISecretStore Create(string provider, string connectionString, AesGcmProtector protector) =>
        new EncryptedSecretStore(CreateInner(provider, connectionString), protector);

    private static ISecretStore CreateInner(string provider, string connectionString) => provider switch
    {
        Postgres => new PostgresSecretStore(connectionString),
        Redis => new RedisSecretStore(ConnectionMultiplexer.Connect(connectionString)),
        Memory => new InMemorySecretStore(),
        _ => throw new ArgumentException($"Unknown database provider '{provider}'.", nameof(provider)),
    };
}
