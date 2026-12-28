using System.Text.RegularExpressions;

namespace Macbeth.Orchestra.Platform;

/// <summary>
/// Pushes images with the Docker CLI. Registry credentials come from the secret store as <c>user:password</c>
/// and are sent to <c>docker login --password-stdin</c>, so they never appear on the command line.
/// </summary>
public sealed partial class DockerRegistry(ICommandRunner runner, Func<string, CancellationToken, Task<string?>> getSecret)
{
    [GeneratedRegex(@"^[a-zA-Z0-9][a-zA-Z0-9._:/@\-]{0,254}$")]
    private static partial Regex ImageReference();

    [GeneratedRegex(@"^[a-zA-Z0-9.\-]+(:\d{1,5})?$")]
    private static partial Regex RegistryHost();

    public async Task<string> PushAsync(string reference, string? registry, string? credentialSecret, CancellationToken cancellationToken = default)
    {
        if (!ImageReference().IsMatch(reference))
        {
            throw new ArgumentException("Image reference contains invalid characters.", nameof(reference));
        }

        if (!string.IsNullOrEmpty(registry))
        {
            if (!RegistryHost().IsMatch(registry))
            {
                throw new ArgumentException("Registry must be a host name, optionally with a port.", nameof(registry));
            }

            if (!string.IsNullOrEmpty(credentialSecret))
            {
                var secret = await getSecret(credentialSecret, cancellationToken)
                    ?? throw new ArgumentException($"Secret '{credentialSecret}' does not exist.", nameof(credentialSecret));
                var separator = secret.IndexOf(':');
                if (separator <= 0)
                {
                    throw new InvalidOperationException("Registry secret must be stored as 'user:password'.");
                }

                var user = secret[..separator];
                var password = secret[(separator + 1)..];
                var login = await runner.RunAsync("docker", ["login", registry, "-u", user, "--password-stdin"], password, cancellationToken);
                if (login.ExitCode != 0)
                {
                    throw new InvalidOperationException($"docker login failed (exit {login.ExitCode}): {login.Stderr.Trim()}");
                }
            }
        }

        var push = await runner.RunAsync("docker", ["push", reference], null, cancellationToken);
        if (push.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker push failed (exit {push.ExitCode}): {push.Stderr.Trim()}");
        }

        return push.Stdout;
    }
}
