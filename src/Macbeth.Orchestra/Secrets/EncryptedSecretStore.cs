using Macbeth.Core.Security;

namespace Macbeth.Orchestra.Secrets;

/// <summary>Encrypts every value with AES-GCM before delegating to the underlying database store.</summary>
public sealed class EncryptedSecretStore(ISecretStore inner, AesGcmProtector protector) : ISecretStore
{
    public Task SetAsync(string name, string value, CancellationToken cancellationToken = default)
    {
        SecretNames.Validate(name);
        return inner.SetAsync(name, protector.Protect(value), cancellationToken);
    }

    public async Task<string?> GetAsync(string name, CancellationToken cancellationToken = default)
    {
        SecretNames.Validate(name);
        var token = await inner.GetAsync(name, cancellationToken).ConfigureAwait(false);
        return token is null ? null : protector.Unprotect(token);
    }

    public Task<bool> DeleteAsync(string name, CancellationToken cancellationToken = default)
    {
        SecretNames.Validate(name);
        return inner.DeleteAsync(name, cancellationToken);
    }

    public Task<IReadOnlyList<string>> ListNamesAsync(CancellationToken cancellationToken = default) =>
        inner.ListNamesAsync(cancellationToken);
}
