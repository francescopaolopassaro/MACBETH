using System.Security.Cryptography;
using System.Text;

namespace Macbeth.Core.Security;

/// <summary>
/// The server side of SCRAM-SHA-256 (RFC 5802 and 7677), against a verifier made with
/// <see cref="PasswordHasher.HashScram"/>. One object is one exchange.
/// </summary>
public sealed class ScramSha256
{
    public const string Mechanism = "SCRAM-SHA-256";

    // What an unknown user is challenged with stays the same for one run, so that names cannot be told apart.
    private static readonly byte[] Unknown = RandomNumberGenerator.GetBytes(32);

    private readonly string _bare;
    private readonly string _serverFirst;
    private readonly string _binding;
    private readonly string _nonce;
    private readonly PasswordHasher.ScramVerifier? _verifier;

    private ScramSha256(string user, string bare, string binding, string nonce, PasswordHasher.ScramVerifier? verifier)
    {
        User = user;
        _bare = bare;
        _binding = binding;
        _nonce = nonce;
        _verifier = verifier;
        var salt = verifier?.Salt ?? HMACSHA256.HashData(Unknown, Encoding.UTF8.GetBytes(user))[..16];
        _serverFirst = $"r={nonce},s={Convert.ToBase64String(salt)},i={verifier?.Iterations ?? PasswordHasher.DefaultIterations}";
    }

    /// <summary>The name the client gave. Proven only once <see cref="Finish"/> has answered.</summary>
    public string User { get; }

    /// <summary>The server's first message, to be sent to the client.</summary>
    public byte[] Challenge => Encoding.UTF8.GetBytes(_serverFirst);

    /// <summary>Reads the client's first message; null when it is not one. <paramref name="storedHash"/> gives the hash of a user.</summary>
    public static ScramSha256? Start(ReadOnlySpan<byte> clientFirst, Func<string, string?> storedHash)
    {
        var text = Encoding.UTF8.GetString(clientFirst);
        var header = text.StartsWith("n,,", StringComparison.Ordinal) ? "n,," : text.StartsWith("y,,", StringComparison.Ordinal) ? "y,," : null;
        if (header is null) return null;
        var bare = text[header.Length..];
        var fields = bare.Split(',');
        if (fields.Length < 2 || !fields[0].StartsWith("n=", StringComparison.Ordinal) || !fields[1].StartsWith("r=", StringComparison.Ordinal) || fields[1].Length == 2)
        {
            return null;
        }

        var user = fields[0][2..].Replace("=2C", ",", StringComparison.Ordinal).Replace("=3D", "=", StringComparison.Ordinal);
        var nonce = fields[1][2..] + Convert.ToBase64String(RandomNumberGenerator.GetBytes(18));
        return new ScramSha256(user, bare, Convert.ToBase64String(Encoding.ASCII.GetBytes(header)), nonce,
            PasswordHasher.ParseScram(storedHash(user)));
    }

    /// <summary>The server's signature when the client's proof is right; null when it is not.</summary>
    public byte[]? Finish(ReadOnlySpan<byte> clientFinal)
    {
        var text = Encoding.UTF8.GetString(clientFinal);
        var at = text.LastIndexOf(",p=", StringComparison.Ordinal);
        if (at < 0) return null;
        var withoutProof = text[..at];
        var fields = withoutProof.Split(',');
        if (fields.Length < 2 || fields[0] != "c=" + _binding || fields[1] != "r=" + _nonce) return null;
        Span<byte> proof = stackalloc byte[32];
        if (!Convert.TryFromBase64String(text[(at + 3)..], proof, out var length) || length != 32 || _verifier is null) return null;

        var message = Encoding.UTF8.GetBytes($"{_bare},{_serverFirst},{withoutProof}");
        var signature = HMACSHA256.HashData(_verifier.StoredKey, message);
        for (var i = 0; i < 32; i++) proof[i] ^= signature[i]; // now the client key
        if (!CryptographicOperations.FixedTimeEquals(SHA256.HashData(proof), _verifier.StoredKey)) return null;
        return Encoding.ASCII.GetBytes("v=" + Convert.ToBase64String(HMACSHA256.HashData(_verifier.ServerKey, message)));
    }
}
