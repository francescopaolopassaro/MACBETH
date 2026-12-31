using System.Text.Json;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;

namespace Macbeth.Orchestra.Auth;

/// <summary>
/// Local Orchestra users with a password (PBKDF2 hash) and a "must change password" flag.
/// Users are stored as encrypted secrets, so they survive restarts on any database the wizard chose.
/// The first start creates the default account <c>admin</c> / <c>admin</c>, which must be changed at first login.
/// </summary>
public sealed class LocalUserService(ISecretStore secrets)
{
    public const string DefaultUser = "admin";
    public const string DefaultPassword = "admin";
    public const int MinimumPasswordLength = 12;

    public sealed record UserRecord(string PasswordHash, bool MustChangePassword, string Role);

    public sealed record LoginResult(bool Succeeded, string? User, ApiRole Role, bool MustChangePassword);

    private static string SecretName(string user) => "orchestra.user." + user;

    /// <summary>
    /// Creates the default admin account when no such user exists yet. Idempotent. With <paramref name="initialPassword"/>
    /// (12 characters or more) the account starts with it instead of "admin", which only works on the server itself; either
    /// must be changed at the first login.
    /// </summary>
    public async Task EnsureDefaultAdminAsync(CancellationToken cancellationToken = default, string? initialPassword = null)
    {
        if (initialPassword is { Length: > 0 and < 12 }) throw new ArgumentException("The initial password has at least 12 characters.", nameof(initialPassword));
        if (await secrets.GetAsync(SecretName(DefaultUser), cancellationToken) is not null)
        {
            return;
        }

        var record = new UserRecord(PasswordHasher.Hash(string.IsNullOrEmpty(initialPassword) ? DefaultPassword : initialPassword), MustChangePassword: true, Role: nameof(ApiRole.Admin));
        await secrets.SetAsync(SecretName(DefaultUser), JsonSerializer.Serialize(record), cancellationToken);
    }

    public async Task<LoginResult> LoginAsync(string user, string password, CancellationToken cancellationToken = default)
    {
        var record = await LoadAsync(user, cancellationToken);
        if (record is null || !PasswordHasher.Verify(password, record.PasswordHash))
        {
            return new LoginResult(false, null, ApiRole.Reader, false);
        }

        return new LoginResult(true, user, Enum.Parse<ApiRole>(record.Role), record.MustChangePassword);
    }

    /// <summary>Changes the password after checking the current one. Returns an error message, or null on success.</summary>
    public async Task<string?> ChangePasswordAsync(string user, string currentPassword, string newPassword, CancellationToken cancellationToken = default)
    {
        var record = await LoadAsync(user, cancellationToken);
        if (record is null || !PasswordHasher.Verify(currentPassword, record.PasswordHash))
        {
            return "The current password is wrong.";
        }

        if (newPassword.Length < MinimumPasswordLength)
        {
            return $"The new password must be at least {MinimumPasswordLength} characters.";
        }

        if (newPassword.Equals(DefaultPassword, StringComparison.Ordinal) || newPassword.Equals(user, StringComparison.OrdinalIgnoreCase))
        {
            return "Choose a password that is not the default or the user name.";
        }

        var updated = record with { PasswordHash = PasswordHasher.Hash(newPassword), MustChangePassword = false };
        await secrets.SetAsync(SecretName(user), JsonSerializer.Serialize(updated), cancellationToken);
        return null;
    }

    public sealed record Account(string Name, ApiRole Role, bool MustChangePassword);

    public static bool IsValidName(string name) =>
        name.Length is >= 1 and <= 64 && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.');

    /// <summary>The account as it is now, or null when there is none.</summary>
    public async Task<Account?> FindAsync(string user, CancellationToken cancellationToken = default) =>
        await LoadAsync(user, cancellationToken) is { } record ? new Account(user, Enum.Parse<ApiRole>(record.Role), record.MustChangePassword) : null;

    public async Task<IReadOnlyList<Account>> ListAsync(CancellationToken cancellationToken = default)
    {
        var accounts = new List<Account>();
        foreach (var name in (await secrets.ListNamesAsync(cancellationToken)).Where(n => n.StartsWith(SecretName(string.Empty), StringComparison.Ordinal)).Order(StringComparer.Ordinal))
        {
            if (await FindAsync(name[SecretName(string.Empty).Length..], cancellationToken) is { } account) accounts.Add(account);
        }

        return accounts;
    }

    /// <summary>
    /// Adds an account, or gives an existing one this password and role. The password must be changed at its next
    /// login. Returns an error message, or null on success.
    /// </summary>
    public async Task<string?> SetAsync(string user, string password, ApiRole role, CancellationToken cancellationToken = default)
    {
        if (!IsValidName(user)) return "A user name is 1-64 letters, digits, '.', '_' or '-'.";
        if (password.Length < MinimumPasswordLength) return $"The password must be at least {MinimumPasswordLength} characters.";
        if (user == DefaultUser && role != ApiRole.Admin) return $"'{DefaultUser}' stays an administrator.";
        var record = new UserRecord(PasswordHasher.Hash(password), MustChangePassword: true, Role: role.ToString());
        await secrets.SetAsync(SecretName(user), JsonSerializer.Serialize(record), cancellationToken);
        return null;
    }

    /// <summary>Gives an existing account another role; its password stays. Returns an error message, or null on success.</summary>
    public async Task<string?> SetRoleAsync(string user, ApiRole role, CancellationToken cancellationToken = default)
    {
        if (user == DefaultUser && role != ApiRole.Admin) return $"'{DefaultUser}' stays an administrator.";
        if (await LoadAsync(user, cancellationToken) is not { } record) return "A new user needs a password.";
        await secrets.SetAsync(SecretName(user), JsonSerializer.Serialize(record with { Role = role.ToString() }), cancellationToken);
        return null;
    }

    /// <summary>False when there is no such account. The default one cannot be removed: it would come back with its default password.</summary>
    public async Task<bool> DeleteAsync(string user, CancellationToken cancellationToken = default)
    {
        if (user == DefaultUser) throw new ArgumentException($"'{DefaultUser}' cannot be removed.");
        return IsValidName(user) && await secrets.DeleteAsync(SecretName(user), cancellationToken);
    }

    public async Task<bool> MustChangePasswordAsync(string user, CancellationToken cancellationToken = default)
    {
        var record = await LoadAsync(user, cancellationToken);
        return record is null || record.MustChangePassword;
    }

    private async Task<UserRecord?> LoadAsync(string user, CancellationToken cancellationToken)
    {
        if (!IsValidName(user)) return null;
        var json = await secrets.GetAsync(SecretName(user), cancellationToken);
        return json is null ? null : JsonSerializer.Deserialize<UserRecord>(json);
    }
}
