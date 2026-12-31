using System.Globalization;
using System.Text;
using Macbeth.Core;

namespace Macbeth.Delivery;

/// <summary>
/// The retained message of each topic, kept in a file: one line for each change, the last one wins, rewritten when
/// most lines are outdated. The map is guarded by the broker, the file by this class.
/// </summary>
internal sealed class RetainedStore
{
    private readonly string _path;
    private readonly object _file = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, MessageEnvelope> _messages = new(StringComparer.Ordinal);
    private int _lines;

    public RetainedStore(string path)
    {
        _path = path;
        if (!File.Exists(path)) return;
        var text = File.ReadAllText(path);
        // A line cut short by a stop is dropped.
        foreach (var line in text[..(text.LastIndexOf('\n') + 1)].Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var f = line.TrimEnd('\r').Split(' ');
            if (f.Length is not (5 or 6)) continue;
            var topic = Decode(f[0]);
            if (f[4].Length == 0) _messages.TryRemove(topic, out _);
            else
            {
                _messages[topic] = new MessageEnvelope(topic, Convert.FromBase64String(f[4]), long.Parse(f[1], CultureInfo.InvariantCulture),
                    f[3] == "-" ? null : Decode(f[3][1..]))
                {
                    DeliveryQos = byte.Parse(f[2], CultureInfo.InvariantCulture),
                    Properties = f.Length == 6 ? Convert.FromBase64String(f[5]) : default(ReadOnlyMemory<byte>),
                };
            }
        }

        Rewrite();
    }

    public IEnumerable<MessageEnvelope> Messages => _messages.Values;

    /// <summary>Changes the map only; an empty payload clears the topic. Follow with <see cref="Save"/>.</summary>
    public void Set(MessageEnvelope message)
    {
        if (message.Payload.IsEmpty) _messages.TryRemove(message.Topic, out _);
        else _messages[message.Topic] = message;
    }

    /// <summary>Writes what the map holds now for the topic to disk.</summary>
    public void Save(string topic)
    {
        lock (_file)
        {
            if (_lines >= (2 * _messages.Count) + 1000)
            {
                Rewrite();
                return;
            }

            var line = _messages.TryGetValue(topic, out var message) ? Line(message) : $"{Encode(topic)} 0 0 - \n";
            Write(_path, FileMode.Append, line);
            _lines++;
        }
    }

    private void Rewrite()
    {
        var messages = _messages.Values.ToList();
        Write(_path + ".tmp", FileMode.Create, string.Concat(messages.Select(Line)));
        File.Move(_path + ".tmp", _path, overwrite: true);
        _lines = messages.Count;
    }

    private static void Write(string path, FileMode mode, string text)
    {
        using var file = new FileStream(path, mode, FileAccess.Write);
        file.Write(Encoding.UTF8.GetBytes(text));
        file.Flush(flushToDisk: true);
    }

    private static string Line(MessageEnvelope m) => string.Create(CultureInfo.InvariantCulture,
        $"{Encode(m.Topic)} {m.TimestampMs} {m.DeliveryQos} {(m.Key is null ? "-" : "=" + Encode(m.Key))} {Convert.ToBase64String(m.Payload.Span)}{(m.Properties.IsEmpty ? "" : " " + Convert.ToBase64String(m.Properties.Span))}\n");

    private static string Encode(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));

    private static string Decode(string base64) => Encoding.UTF8.GetString(Convert.FromBase64String(base64));
}
