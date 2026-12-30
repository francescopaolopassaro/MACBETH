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

    public async Task<bool> MustChangePasswordAsync(string user, CancellationToken cancellationToken = default)
    {
        var record = await LoadAsync(user, cancellationToken);
        return record is null || record.MustChangePassword;
    }

    private async Task<UserRecord?> LoadAsync(string user, CancellationToken cancellationToken)
    {
        var json = await secrets.GetAsync(SecretName(user), cancellationToken);
        return json is null ? null : JsonSerializer.Deserialize<UserRecord>(json);
    }
}
