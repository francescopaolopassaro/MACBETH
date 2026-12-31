using System.Collections.Concurrent;
using System.Net;
using Macbeth.Core.Security;

namespace Macbeth.Protocol.Line;

// What a user of the line protocol (LOGIN) may do. The token (AUTH) is not held to any of this.
public sealed partial class LineServer
{
    private const int LoginFailures = 20;
    private static readonly TimeSpan LoginWindow = TimeSpan.FromMinutes(15);
    private readonly ConcurrentDictionary<IPAddress, (int Failed, long Until)> _loginFailures = new();

    /// <summary>The user of a <c>LOGIN name password</c> line, or null. After 20 wrong ones an address waits.</summary>
    private string? Login(string line, IPAddress address)
    {
        var parts = line.TrimEnd('\r', '\n').Split(' ', 3);
        var now = Environment.TickCount64;
        var failed = _loginFailures.TryGetValue(address, out var entry) && entry.Until > now ? entry.Failed : 0;
        if (failed >= LoginFailures || parts.Length != 3 || _options.Users?.TryGetValue(parts[1], out var hash) != true
            || !PasswordHasher.Verify(parts[2], hash!))
        {
            if (_loginFailures.Count >= 10_000) _loginFailures.Clear();
            _loginFailures[address] = (failed + 1, now + (long)LoginWindow.TotalMilliseconds);
            return null;
        }

        return parts[1];
    }

    private bool Granted(string user, AclAction action, string name) => _options.Acl?.IsGranted(user, action, name) == true;

    /// <summary>
    /// Whether the user may run this command: only what a rule allows. Queues are <c>$queue/name</c>, exchanges
    /// <c>$exchange/name</c>, locks <c>$lock/tenant/name</c>. What manages the server is for the token.
    /// </summary>
    private bool Permitted(string user, string command, string[] w)
    {
        string At(int i) => i < w.Length ? w[i] : string.Empty;
        return command switch
        {
            "PING" or "RATE" or "READ" or "TBEGIN" or "TCOMMIT" or "TABORT" => true, // READ shows only what may be read
            "PUB" or "BULK" or "PPUB" or "TPUB" or "TPPUB" => Granted(user, AclAction.Publish, At(1)),
            "PJOIN" or "PBEAT" or "PLEAVE" or "PPOLL" or "PCOMMIT" or "PLAG" or "TOFFSET" => Granted(user, AclAction.Subscribe, At(1)),
            "QPUB" => Granted(user, AclAction.Publish, "$queue/" + At(1)),
            "QDEQ" or "QACK" or "QNACK" or "QSTATS" => Granted(user, AclAction.Subscribe, "$queue/" + At(1)),
            "XPUB" => Granted(user, AclAction.Publish, "$exchange/" + At(1)),
            "LOCK" or "UNLOCK" => Granted(user, AclAction.Publish, $"$lock/{At(1)}/{At(2)}"),
            _ => false,
        };
    }
}
