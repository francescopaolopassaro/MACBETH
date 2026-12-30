using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.RegularExpressions;

namespace Macbeth.Integration.Tests;

/// <summary>Enough of the Redis protocol for the secret stores of both servers. Not Redis: what needs a real one is not proved here.</summary>
internal sealed class FakeRedis : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);

    public ConcurrentDictionary<string, string> Data { get; } = new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, string>> _hashes = new(StringComparer.Ordinal);

    public FakeRedis()
    {
        _listener.Start();
        _ = AcceptAsync();
    }

    public string Address => $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

    public void Dispose() => _listener.Stop();

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync();
                _ = Task.Run(() => ServeAsync(client)); // the reads block: a thread each
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
            // stopped
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        using var _ = client;
        var stream = client.GetStream();
        using var reader = new BufferedStream(stream);
        try
        {
            while (ReadLine(reader) is { } head && head.StartsWith('*'))
            {
                var words = new string[int.Parse(head[1..])];
                for (var i = 0; i < words.Length; i++)
                {
                    var bytes = new byte[int.Parse(ReadLine(reader)![1..])];
                    reader.ReadExactly(bytes);
                    ReadLine(reader);
                    words[i] = Encoding.Latin1.GetString(bytes); // byte for byte
                }

                await stream.WriteAsync(Encoding.Latin1.GetBytes(Answer(words)));
            }
        }
        catch (Exception ex) when (ex is IOException or EndOfStreamException)
        {
            // the client went away
        }
    }

    private static string? ReadLine(Stream stream)
    {
        var line = new StringBuilder();
        while (true)
        {
            var b = stream.ReadByte();
            if (b < 0) return null;
            if (b == '\n') return line.ToString().TrimEnd('\r');
            line.Append((char)b);
        }
    }

    private static string Bulk(string? value) => value is null ? "$-1\r\n" : $"${value.Length}\r\n{value}\r\n";

    private string Answer(string[] w)
    {
        switch (w[0].ToUpperInvariant())
        {
            case "PING": return w.Length > 1 ? Bulk(w[1]) : "+PONG\r\n";
            case "ECHO": return Bulk(w[1]);
            case "AUTH" or "SELECT" or "CLIENT": return "+OK\r\n";
            case "GET": return Bulk(Data.TryGetValue(w[1], out var value) ? value : null);
            case "SET": // expiry is not kept: the tests do not wait for it
                if (w.Contains("NX", StringComparer.OrdinalIgnoreCase)) return Data.TryAdd(w[1], w[2]) ? "+OK\r\n" : "$-1\r\n";
                Data[w[1]] = w[2];
                return "+OK\r\n";
            case "SETEX" or "PSETEX":
                Data[w[1]] = w[3];
                return "+OK\r\n";
            case "DEL" or "UNLINK": return Data.TryRemove(w[1], out var _) | _hashes.TryRemove(w[1], out var _) ? ":1\r\n" : ":0\r\n";
            case "EXISTS": return Data.ContainsKey(w[1]) || _hashes.ContainsKey(w[1]) ? ":1\r\n" : ":0\r\n";
            case "INCR" or "INCRBY":
                return $":{Data.AddOrUpdate(w[1], "1", (_, n) => (long.Parse(n) + 1).ToString())}\r\n";
            case "EXPIRE" or "PEXPIRE": return ":1\r\n";
            case "PTTL": return ":1000\r\n";
            case "TTL": return ":1\r\n";
            case "HSET" or "HMSET":
                var hash = _hashes.GetOrAdd(w[1], _ => new ConcurrentDictionary<string, string>(StringComparer.Ordinal));
                for (var i = 2; i + 1 < w.Length; i += 2) hash[w[i]] = w[i + 1];
                return w[0].Equals("HSET", StringComparison.OrdinalIgnoreCase) ? ":1\r\n" : "+OK\r\n";
            case "HINCRBY":
                var counted = _hashes.GetOrAdd(w[1], _ => new ConcurrentDictionary<string, string>(StringComparer.Ordinal));
                return $":{counted.AddOrUpdate(w[2], w[3], (_, n) => (long.Parse(n) + long.Parse(w[3])).ToString())}\r\n";
            case "HGETALL":
                var fields = _hashes.TryGetValue(w[1], out var found) ? found.ToArray() : [];
                return $"*{fields.Length * 2}\r\n" + string.Concat(fields.Select(f => Bulk(f.Key) + Bulk(f.Value)));
            case "SCAN":
                var match = Array.FindIndex(w, a => a.Equals("MATCH", StringComparison.OrdinalIgnoreCase));
                var pattern = "^" + Regex.Escape(match < 0 ? "*" : w[match + 1]).Replace("\\*", ".*") + "$";
                var keys = Data.Keys.Where(k => Regex.IsMatch(k, pattern)).ToList();
                return "*2\r\n" + Bulk("0") + $"*{keys.Count}\r\n" + string.Concat(keys.Select(Bulk));
            case "SUBSCRIBE": return "*3\r\n" + Bulk("subscribe") + Bulk(w[1]) + ":1\r\n";
            default: return "-ERR unknown command\r\n";
        }
    }
}
