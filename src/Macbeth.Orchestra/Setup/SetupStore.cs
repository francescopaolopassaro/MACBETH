using System.Text.Json;
using Macbeth.Core.Security;

namespace Macbeth.Orchestra.Setup;

/// <summary>
/// The file written by the setup wizard: which database to use and the admin key hash.
/// The connection string is stored encrypted (AES-GCM) with the master key.
/// </summary>
public sealed record SetupFile(string Provider, string ProtectedConnectionString, string AdminKeyHash, DateTimeOffset CreatedUtc);

/// <summary>Reads and writes the setup file and the master key used to protect secrets at rest.</summary>
public static class SetupStore
{
    public const string FileName = "macbeth.setup.json";
    public const string MasterKeyFileName = "master.key";
    public const string MasterKeyEnvironmentVariable = "MACBETH_MASTER_KEY";

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    /// <summary>
    /// Returns the master key protector. Source order: the <c>MACBETH_MASTER_KEY</c> environment variable (base64, 32 bytes),
    /// then <c>master.key</c> in the data directory. The file is created only when <paramref name="create"/> is true.
    /// For production, prefer the environment variable fed from a secret manager, and keep the file out of backups and images.
    /// </summary>
    public static AesGcmProtector LoadMasterKey(string dataDirectory, bool create)
    {
        var fromEnvironment = Environment.GetEnvironmentVariable(MasterKeyEnvironmentVariable);
        if (!string.IsNullOrWhiteSpace(fromEnvironment))
        {
            return new AesGcmProtector(Convert.FromBase64String(fromEnvironment));
        }

        var path = Path.Combine(dataDirectory, MasterKeyFileName);
        if (!File.Exists(path))
        {
            if (!create)
            {
                throw new InvalidOperationException($"No master key found. Set {MasterKeyEnvironmentVariable} or run the setup wizard (--setup).");
            }

            Directory.CreateDirectory(dataDirectory);
            File.WriteAllText(path, Convert.ToBase64String(AesGcmProtector.GenerateKey()));
        }

        return new AesGcmProtector(Convert.FromBase64String(File.ReadAllText(path).Trim()));
    }

    public static SetupFile? Load(string dataDirectory)
    {
        var path = Path.Combine(dataDirectory, FileName);
        return File.Exists(path) ? JsonSerializer.Deserialize<SetupFile>(File.ReadAllText(path), JsonOptions) : null;
    }

    public static void Save(string dataDirectory, SetupFile setup)
    {
        Directory.CreateDirectory(dataDirectory);
        var path = Path.Combine(dataDirectory, FileName);
        var temp = path + ".tmp";
        File.WriteAllText(temp, JsonSerializer.Serialize(setup, JsonOptions));
        File.Move(temp, path, overwrite: true);
    }
}
