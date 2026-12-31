using System.Security.Cryptography;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;

namespace Macbeth.Orchestra.Setup;

/// <summary>
/// Changes the master key: every value in the secret database, and the connection string of the setup file, is
/// encrypted again with the new one. Run it with the servers stopped. It can be run again after an interruption.
/// </summary>
public static class MasterKeyRotation
{
    /// <summary>
    /// The old key is the one the server uses (<c>MACBETH_MASTER_KEY</c> or <c>master.key</c>); the new one is read from
    /// <paramref name="newKeyFile"/>, which is made when it does not exist.
    /// </summary>
    public static async Task RunAsync(TextWriter output, string dataDirectory, string newKeyFile, CancellationToken cancellationToken = default)
    {
        var setup = SetupStore.Load(dataDirectory) ?? throw new InvalidOperationException("There is no setup file: nothing is kept in a database.");
        if (!File.Exists(newKeyFile))
        {
            await File.WriteAllTextAsync(newKeyFile, Convert.ToBase64String(AesGcmProtector.GenerateKey()), cancellationToken);
        }

        var newText = (await File.ReadAllTextAsync(newKeyFile, cancellationToken)).Trim();
        using var newKey = new AesGcmProtector(Convert.FromBase64String(newText));
        using var oldKey = SetupStore.LoadMasterKey(dataDirectory, create: false);

        var connection = string.Empty;
        if (setup.ProtectedConnectionString.Length > 0)
        {
            connection = TryOpen(newKey, setup.ProtectedConnectionString) ?? oldKey.Unprotect(setup.ProtectedConnectionString);
        }

        var count = 0;
        if (setup.Provider != SecretStoreFactory.Memory)
        {
            var store = SecretStoreFactory.Raw(setup.Provider, connection);
            var pending = new List<(string Name, string Value)>();
            // Everything is read first: with a wrong key nothing is changed.
            foreach (var name in await store.ListNamesAsync(cancellationToken))
            {
                if (await store.GetAsync(name, cancellationToken) is { } token && TryOpen(newKey, token) is null)
                {
                    pending.Add((name, oldKey.Unprotect(token)));
                }
            }

            foreach (var (name, value) in pending)
            {
                await store.SetAsync(name, newKey.Protect(value), cancellationToken);
                count++;
            }
        }

        if (connection.Length > 0)
        {
            SetupStore.Save(dataDirectory, setup with { ProtectedConnectionString = newKey.Protect(connection) });
        }

        await output.WriteLineAsync($"{count} values encrypted with the new key.");
        var keyFile = Path.Combine(dataDirectory, SetupStore.MasterKeyFileName);
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(SetupStore.MasterKeyEnvironmentVariable)))
        {
            await File.WriteAllTextAsync(keyFile, newText, cancellationToken);
            await output.WriteLineAsync($"{keyFile} now holds the new key.");
        }
        else
        {
            await output.WriteLineAsync($"Set {SetupStore.MasterKeyEnvironmentVariable} to the key in {newKeyFile} before starting the servers.");
        }
    }

    private static string? TryOpen(AesGcmProtector key, string token)
    {
        try
        {
            return key.Unprotect(token);
        }
        catch (CryptographicException)
        {
            return null;
        }
    }
}
