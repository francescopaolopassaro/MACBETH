using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Macbeth.Delivery;
using Macbeth.Delivery.Replication;

namespace Macbeth.Protocol.Line;

public sealed record LineServerOptions
{
    public string IpAddress { get; init; } = "127.0.0.1";

    /// <summary>0 picks a free port.</summary>
    public int Port { get; init; } = 1884;

    /// <summary>A client must send <c>AUTH token</c> first. At least 16 characters.</summary>
    public string? Token { get; init; }

    /// <summary>
    /// Users who log in with <c>LOGIN name password</c> (PBKDF2 hashes of <c>PasswordHasher</c>). Unlike the token they
    /// may do only what a rule of <see cref="Acl"/> allows.
    /// </summary>
    public IReadOnlyDictionary<string, string>? Users { get; init; }

    public Macbeth.Core.Security.TopicAcl? Acl { get; init; }

    /// <summary>Time a client has for the TLS handshake and for <c>AUTH</c>.</summary>
    public TimeSpan HandshakeTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>TLS for every connection.</summary>
    public X509Certificate2? Certificate { get; init; }

    /// <summary>With TLS: clients must present a certificate signed by this authority.</summary>
    public X509Certificate2? ClientAuthority { get; init; }

    /// <summary>Accept clients from the network without token or client certificate.</summary>
    public bool AllowAnonymous { get; init; }

    public int MaxConnections { get; init; } = 1024;

    /// <summary>
    /// Where <c>LOCK</c> and <c>UNLOCK</c> keep their locks: give the store of the HTTP API so that both see the same.
    /// Without it, a clustered broker uses the locks of its replicated log, and another broker refuses the commands.
    /// </summary>
    public Macbeth.Core.State.ILockStore? Locks { get; init; }
}

/// <summary>
/// The line protocol of <c>macbeth-server</c> (Rust) served by the .NET broker: one command per line, replies starting
/// with <c>OK</c> or <c>ERR</c>, lists ending with <c>END</c>. A client of one server works with the other.
/// </summary>
public sealed partial class LineServer : IAsyncDisposable
{
    /// <summary>Longest line accepted (a payload of about 1.5 MiB in base64).</summary>
    private const int MaxLine = 2 * 1024 * 1024;

    private readonly MacbethBroker _broker;
    private readonly LineServerOptions _options;
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentDictionary<TcpClient, Task> _connections = new();
    private Task? _accepting;

    public LineServer(MacbethBroker broker, LineServerOptions? options = null)
    {
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _options = options ?? new LineServerOptions();
        if (_options.Token is { Length: < 16 }) throw new ArgumentException("The token needs at least 16 characters.");
        if (_options.ClientAuthority is not null && _options.Certificate is null) throw new ArgumentException("Client certificates need TLS.");
        var address = IPAddress.Parse(_options.IpAddress);
        if (!IPAddress.IsLoopback(address) && _options.Token is null && _options.Users is not { Count: > 0 } && _options.ClientAuthority is null && !_options.AllowAnonymous)
        {
            throw new ArgumentException("Refusing to listen on the network without a token or client certificates.");
        }

        _listener = new TcpListener(address, _options.Port);
    }

    public int LocalPort => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Start()
    {
        _listener.Start();
        _accepting = Task.Run(AcceptAsync);
    }

    private async Task AcceptAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
            {
                return;
            }

            if (_connections.Count >= _options.MaxConnections)
            {
                client.Dispose();
                continue;
            }

            client.NoDelay = true;
            _connections[client] = Task.CompletedTask;
            _connections[client] = Task.Run(() => ServeAsync(client));
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        try
        {
            var authenticates = _options.Token is not null || _options.Users is { Count: > 0 };
            var guarded = authenticates || _options.Certificate is not null;
            using var handshake = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            if (guarded) handshake.CancelAfter(_options.HandshakeTimeout);
            Stream stream = client.GetStream();
            if (_options.Certificate is { } certificate)
            {
                var secure = new SslStream(stream, false);
                await secure.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = certificate,
                    ClientCertificateRequired = _options.ClientAuthority is not null,
                    RemoteCertificateValidationCallback = (_, peer, _, _) => _options.ClientAuthority is not { } authority || Signed(peer, authority),
                }, handshake.Token).ConfigureAwait(false);
                stream = secure;
            }

            var lines = new LineReader(stream, MaxLine);
            await using var writer = new StreamWriter(stream, new UTF8Encoding(false), 16 * 1024, leaveOpen: true) { NewLine = "\n" };
            string? user = null;
            if (authenticates)
            {
                // The first line must be AUTH <token> or LOGIN <user> <password>; anything else ends the connection.
                if (await lines.ReadAsync(handshake.Token).ConfigureAwait(false) is not { } first) return;
                var sent = first.StartsWith("AUTH ", StringComparison.Ordinal) ? first[5..].TrimEnd() : string.Empty;
                if (first.StartsWith("LOGIN ", StringComparison.Ordinal))
                {
                    user = Login(first, (client.Client.RemoteEndPoint as IPEndPoint)?.Address ?? IPAddress.None);
                }

                var accepted = user is not null
                    || (_options.Token is { } token && CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(sent), Encoding.UTF8.GetBytes(token)));
                await writer.WriteLineAsync(accepted ? "OK" : "ERR authentication required").ConfigureAwait(false);
                await writer.FlushAsync(_stop.Token).ConfigureAwait(false);
                if (!accepted) return;
            }

            var session = new Session { User = user };
            while (await lines.ReadAsync(_stop.Token).ConfigureAwait(false) is { } line)
            {
                await session.ThrottleAsync(line, _stop.Token).ConfigureAwait(false);
                await RunAsync(session, line.TrimEnd(), lines, writer).ConfigureAwait(false);
                await writer.FlushAsync(_stop.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or SocketException or ObjectDisposedException
            or System.Security.Authentication.AuthenticationException or OperationCanceledException)
        {
            // the client is gone, too slow to authenticate, or sent what cannot be read
        }
        finally
        {
            _connections.TryRemove(client, out _);
            client.Dispose();
        }
    }

    private static bool Signed(X509Certificate? certificate, X509Certificate2 authority)
    {
        if (certificate is null) return false;
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(authority);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2")); // client authentication
        return chain.Build(new X509Certificate2(certificate));
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        if (_accepting is not null) await _accepting.ConfigureAwait(false);
        foreach (var client in _connections.Keys) client.Dispose();
        await Task.WhenAll(_connections.Values).ConfigureAwait(false);
        _stop.Dispose();
    }

    /// <summary>Lines of at most a given length: a longer one is an error, so it never grows in memory without limit.</summary>
    private sealed class LineReader(Stream stream, int limit)
    {
        private readonly byte[] _buffer = new byte[64 * 1024];
        private readonly MemoryStream _line = new();
        private int _start;
        private int _end;

        public async ValueTask<string?> ReadAsync(CancellationToken ct)
        {
            _line.SetLength(0);
            while (true)
            {
                if (_start == _end)
                {
                    (_start, _end) = (0, await stream.ReadAsync(_buffer, ct).ConfigureAwait(false));
                    if (_end == 0) return null;
                }

                var newline = Array.IndexOf(_buffer, (byte)'\n', _start, _end - _start);
                var stop = newline < 0 ? _end : newline;
                _line.Write(_buffer, _start, stop - _start);
                _start = newline < 0 ? _end : newline + 1;
                if (_line.Length > limit) throw new InvalidDataException("Line too long.");
                if (newline >= 0) return Encoding.UTF8.GetString(_line.GetBuffer(), 0, (int)_line.Length).TrimEnd('\r');
            }
        }
    }
}
