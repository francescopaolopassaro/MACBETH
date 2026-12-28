namespace Macbeth.Orchestra.Secrets;

/// <summary>
/// Storage for named secrets (cluster credentials, registry logins). Implementations store opaque strings;
/// <see cref="EncryptedSecretStore"/> encrypts them before they reach the database.
/// </summary>
public interface ISecretStore
{
    Task SetAsync(string name, string value, CancellationToken cancellationToken = default);

    Task<string?> GetAsync(string name, CancellationToken cancellationToken = default);

    Task<bool> DeleteAsync(string name, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<string>> ListNamesAsync(CancellationToken cancellationToken = default);
}

/// <summary>Validates secret names: letters, digits, '.', '_' and '-', 1 to 128 characters.</summary>
public static class SecretNames
{
    public static void Validate(string name)
    {
        if (string.IsNullOrEmpty(name) || name.Length > 128 || !name.All(c => char.IsLetterOrDigit(c) || c is '.' or '_' or '-'))
        {
            throw new ArgumentException("Secret names are 1-128 characters: letters, digits, '.', '_' or '-'.", nameof(name));
        }
    }
}
