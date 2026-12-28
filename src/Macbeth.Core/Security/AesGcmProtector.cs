using System.Security.Cryptography;
using System.Text;

namespace Macbeth.Core.Security;

/// <summary>
/// Authenticated encryption (AES-256-GCM) for secrets at rest.
/// Token format: Base64(nonce[12] | tag[16] | ciphertext). A fresh random nonce is used for every value.
/// </summary>
public sealed class AesGcmProtector : IDisposable
{
    private const int KeySize = 32;
    private const int NonceSize = 12;
    private const int TagSize = 16;

    private readonly AesGcm _aes;

    public AesGcmProtector(byte[] key)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (key.Length != KeySize)
        {
            throw new ArgumentException("The master key must be 32 bytes (AES-256).", nameof(key));
        }

        _aes = new AesGcm(key, TagSize);
    }

    public static byte[] GenerateKey() => RandomNumberGenerator.GetBytes(KeySize);

    public string Protect(string plaintext)
    {
        var nonce = RandomNumberGenerator.GetBytes(NonceSize);
        var data = Encoding.UTF8.GetBytes(plaintext);
        var cipher = new byte[data.Length];
        var tag = new byte[TagSize];
        _aes.Encrypt(nonce, data, cipher, tag);

        var token = new byte[NonceSize + TagSize + cipher.Length];
        nonce.CopyTo(token, 0);
        tag.CopyTo(token, NonceSize);
        cipher.CopyTo(token, NonceSize + TagSize);
        return Convert.ToBase64String(token);
    }

    /// <summary>Decrypts a token. Throws <see cref="CryptographicException"/> if it was tampered with or the key is wrong.</summary>
    public string Unprotect(string token)
    {
        var bytes = Convert.FromBase64String(token);
        if (bytes.Length < NonceSize + TagSize)
        {
            throw new CryptographicException("Ciphertext is too short.");
        }

        var nonce = bytes.AsSpan(0, NonceSize);
        var tag = bytes.AsSpan(NonceSize, TagSize);
        var cipher = bytes.AsSpan(NonceSize + TagSize);
        var plain = new byte[cipher.Length];
        _aes.Decrypt(nonce, cipher, tag, plain);
        return Encoding.UTF8.GetString(plain);
    }

    public void Dispose() => _aes.Dispose();
}
