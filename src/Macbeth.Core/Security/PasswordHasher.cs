using System.Security.Cryptography;

namespace Macbeth.Core.Security;

/// <summary>
/// PBKDF2-SHA256 password hashing with a per-password random salt.
/// Format: <c>pbkdf2-sha256$iterations$salt$hash</c> (salt and hash are Base64), or, for users that may also
/// authenticate with SCRAM-SHA-256, <c>scram-sha-256$iterations$salt$storedKey$serverKey</c>.
/// Plaintext passwords should never be stored: keep only the output of <see cref="Hash"/>.
/// </summary>
public static class PasswordHasher
{
    public const int DefaultIterations = 210_000;
    private const string Prefix = "pbkdf2-sha256";
    private const int SaltSize = 16;
    private const int KeySize = 32;

    public static string Hash(string password, int iterations = DefaultIterations)
    {
        ArgumentException.ThrowIfNullOrEmpty(password);
        var salt = RandomNumberGenerator.GetBytes(SaltSize);
        var key = Rfc2898DeriveBytes.Pbkdf2(password, salt, iterations, HashAlgorithmName.SHA256, KeySize);
        return $"{Prefix}${iterations}${Convert.ToBase64String(salt)}${Convert.ToBase64String(key)}";
    }

    private const string ScramPrefix = "scram-sha-256";

    internal sealed record ScramVerifier(int Iterations, byte[] Salt, byte[] StoredKey, byte[] ServerKey);

    /// <summary>
    /// A verifier that also serves SCRAM-SHA-256. It holds keys derived from the password, not the password hash, so
    /// that who reads it cannot log in with it.
    /// </summary>
    public static string HashScram(string password, int iterations = DefaultIterations)
    {
        ArgumentException.ThrowIfNullOrEmpty(password);
        var salt = RandomNumberGenerator.GetBytes(SaltSize);
        var salted = Rfc2898DeriveBytes.Pbkdf2(password, salt, iterations, HashAlgorithmName.SHA256, KeySize);
        var stored = SHA256.HashData(HMACSHA256.HashData(salted, "Client Key"u8));
        var server = HMACSHA256.HashData(salted, "Server Key"u8);
        return $"{ScramPrefix}${iterations}${Convert.ToBase64String(salt)}${Convert.ToBase64String(stored)}${Convert.ToBase64String(server)}";
    }

    internal static ScramVerifier? ParseScram(string? stored)
    {
        var parts = stored?.Split('$');
        if (parts is not { Length: 5 } || parts[0] != ScramPrefix || !int.TryParse(parts[1], out var iterations) || iterations < 10_000)
        {
            return null;
        }

        try
        {
            var verifier = new ScramVerifier(iterations, Convert.FromBase64String(parts[2]), Convert.FromBase64String(parts[3]), Convert.FromBase64String(parts[4]));
            return verifier.StoredKey.Length == KeySize && verifier.ServerKey.Length == KeySize ? verifier : null;
        }
        catch (FormatException)
        {
            return null;
        }
    }

    /// <summary>Constant-time comparison against a stored hash. Malformed hashes never verify.</summary>
    public static bool Verify(string password, string stored)
    {
        if (string.IsNullOrEmpty(password) || string.IsNullOrEmpty(stored))
        {
            return false;
        }

        if (ParseScram(stored) is { } scram)
        {
            var salted = Rfc2898DeriveBytes.Pbkdf2(password, scram.Salt, scram.Iterations, HashAlgorithmName.SHA256, KeySize);
            return CryptographicOperations.FixedTimeEquals(SHA256.HashData(HMACSHA256.HashData(salted, "Client Key"u8)), scram.StoredKey);
        }

        var parts = stored.Split('$');
        if (parts.Length != 4 || parts[0] != Prefix || !int.TryParse(parts[1], out var iterations) || iterations < 10_000)
        {
            return false;
        }

        try
        {
            var salt = Convert.FromBase64String(parts[2]);
            var expected = Convert.FromBase64String(parts[3]);
            var actual = Rfc2898DeriveBytes.Pbkdf2(password, salt, iterations, HashAlgorithmName.SHA256, expected.Length);
            return CryptographicOperations.FixedTimeEquals(actual, expected);
        }
        catch (FormatException)
        {
            return false;
        }
    }
}
