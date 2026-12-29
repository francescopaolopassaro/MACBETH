using System.Globalization;
using System.Text;

namespace Macbeth.Delivery.Replication;

/// <summary>An entry of the replicated log. <paramref name="Data"/> is text without line breaks, empty for a new leader's entry.</summary>
public readonly record struct RaftEntry(long Term, string Data);

/// <summary>What must survive a crash. Every method that changes something returns only once it is on disk.</summary>
public interface IRaftStorage
{
    long Term { get; }

    string? VotedFor { get; }

    void SetState(long term, string? votedFor);

    /// <summary>Index of the last entry; entries are numbered from 1.</summary>
    long LastIndex { get; }

    /// <summary>Entries up to here have been dropped (0: none). <see cref="TermAt"/> still answers for this one.</summary>
    long BaseIndex { get; }

    /// <summary>Drops the entries up to <paramref name="index"/>, which must be in the log. The others stay.</summary>
    void Compact(long index);

    /// <summary>Drops everything: the log now starts after <paramref name="index"/>, whose term is <paramref name="term"/>.</summary>
    void Reset(long index, long term);

    /// <summary>Room taken by the entries kept, about.</summary>
    long SizeBytes { get; }

    /// <summary>Term of the entry at <paramref name="index"/>, 0 for index 0.</summary>
    long TermAt(long index);

    IReadOnlyList<RaftEntry> Entries(long from, int max);

    void Append(IReadOnlyList<RaftEntry> entries);

    /// <summary>Drops the entry at <paramref name="index"/> and everything after it.</summary>
    void TruncateFrom(long index);
}

public sealed class MemoryRaftStorage : IRaftStorage
{
    private readonly List<RaftEntry> _log = [];
    private long _baseTerm;

    public long BaseIndex { get; private set; }

    public long SizeBytes => _log.Sum(e => (long)e.Data.Length);

    public void Compact(long index)
    {
        if (index <= BaseIndex || index > LastIndex) return;
        var term = TermAt(index);
        _log.RemoveRange(0, (int)(index - BaseIndex));
        (BaseIndex, _baseTerm) = (index, term);
    }

    public void Reset(long index, long term)
    {
        _log.Clear();
        (BaseIndex, _baseTerm) = (index, term);
    }

    public long Term { get; private set; }

    public string? VotedFor { get; private set; }

    public void SetState(long term, string? votedFor) => (Term, VotedFor) = (term, votedFor);

    public long LastIndex => BaseIndex + _log.Count;

    public long TermAt(long index) =>
        index == BaseIndex ? _baseTerm : index > BaseIndex && index <= LastIndex ? _log[(int)(index - BaseIndex) - 1].Term : 0;

    public IReadOnlyList<RaftEntry> Entries(long from, int max) => [.. _log.Skip((int)Math.Max(0, from - BaseIndex - 1)).Take(max)];

    public void Append(IReadOnlyList<RaftEntry> entries) => _log.AddRange(entries);

    public void TruncateFrom(long index)
    {
        var keep = (int)Math.Max(0, index - BaseIndex - 1);
        if (keep < _log.Count) _log.RemoveRange(keep, _log.Count - keep);
    }
}

/// <summary>
/// <c>raft.state</c> (term and vote, replaced atomically) and <c>raft.log</c> (one <c>term data</c> line per entry,
/// after a <c>B index term</c> line when the head has been dropped), the same files as the Rust <c>FileStorage</c>. Only the term and position of each entry are kept in memory.
/// </summary>
public sealed class FileRaftStorage : IRaftStorage, IDisposable
{
    private readonly string _directory;
    private FileStream _log;
    private readonly List<(long Term, long Position)> _index = [];
    private long _end;
    private long _baseTerm;

    public FileRaftStorage(string directory)
    {
        _directory = directory;
        Directory.CreateDirectory(directory);
        var state = Path.Combine(directory, "raft.state");
        if (File.Exists(state))
        {
            var words = File.ReadAllText(state).Split([' ', '\r', '\n'], StringSplitOptions.RemoveEmptyEntries);
            Term = words.Length > 0 && long.TryParse(words[0], out var term) ? term : throw new InvalidDataException("Bad raft.state.");
            VotedFor = words.Length > 1 ? words[1] : null;
        }

        _log = Open();
        var bytes = new byte[_log.Length];
        _log.ReadExactly(bytes);
        var start = 0;
        // A line without its newline was cut by a crash.
        for (int newline; (newline = Array.IndexOf(bytes, (byte)'\n', start)) >= 0; start = newline + 1)
        {
            if (start == 0 && bytes[0] == (byte)'B')
            {
                var header = Encoding.ASCII.GetString(bytes, 0, newline).Split(' ');
                if (header.Length != 3 || !long.TryParse(header[1], out var index) || !long.TryParse(header[2], out _baseTerm))
                {
                    throw new InvalidDataException("Bad raft.log.");
                }

                BaseIndex = index;
                _end = newline + 1;
                continue;
            }

            var space = Array.IndexOf(bytes, (byte)' ', start, newline - start);
            if (space < 0 || !long.TryParse(Encoding.ASCII.GetString(bytes, start, space - start), out var term)) break;
            _index.Add((term, start));
            _end = newline + 1;
        }

        _log.SetLength(_end);
    }

    public long Term { get; private set; }

    public string? VotedFor { get; private set; }

    public void SetState(long term, string? votedFor)
    {
        PartitionedTopic.WriteAtomic(Path.Combine(_directory, "raft.state"), string.Create(CultureInfo.InvariantCulture, $"{term} {votedFor}\n"));
        (Term, VotedFor) = (term, votedFor);
    }

    public long BaseIndex { get; private set; }

    public long SizeBytes => _end;

    public long LastIndex => BaseIndex + _index.Count;

    public long TermAt(long index) =>
        index == BaseIndex ? _baseTerm : index > BaseIndex && index <= LastIndex ? _index[(int)(index - BaseIndex) - 1].Term : 0;

    public void Compact(long index)
    {
        if (index > BaseIndex && index <= LastIndex) Rewrite(index, TermAt(index), (int)(index - BaseIndex));
    }

    public void Reset(long index, long term) => Rewrite(index, term, _index.Count);

    private FileStream Open() => new(Path.Combine(_directory, "raft.log"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read);

    /// <summary>Replaces <c>raft.log</c> with a header and the entries from position <paramref name="keep"/>, atomically.</summary>
    private void Rewrite(long baseIndex, long baseTerm, int keep)
    {
        var header = Encoding.ASCII.GetBytes(string.Create(CultureInfo.InvariantCulture, $"B {baseIndex} {baseTerm}\n"));
        var from = keep < _index.Count ? _index[keep].Position : _end;
        var path = Path.Combine(_directory, "raft.log");
        using (var output = new FileStream(path + ".tmp", FileMode.Create, FileAccess.Write))
        {
            output.Write(header);
            _log.Position = from;
            var buffer = new byte[64 * 1024];
            for (var left = _end - from; left > 0;)
            {
                var read = _log.Read(buffer, 0, (int)Math.Min(buffer.Length, left));
                if (read == 0) throw new IOException("raft.log ended early.");
                output.Write(buffer, 0, read);
                left -= read;
            }

            output.Flush(flushToDisk: true);
        }

        _log.Dispose();
        try
        {
            File.Move(path + ".tmp", path, overwrite: true);
        }
        finally
        {
            _log = Open(); // the old one when the move failed
        }

        var shift = header.Length - from;
        var kept = _index.Skip(keep).Select(e => (e.Term, e.Position + shift)).ToList();
        _index.Clear();
        _index.AddRange(kept);
        _end += shift;
        (BaseIndex, _baseTerm) = (baseIndex, baseTerm);
    }

    public IReadOnlyList<RaftEntry> Entries(long from, int max)
    {
        if (from <= BaseIndex) return [];
        var first = (int)(from - BaseIndex - 1);
        var count = Math.Min(max, _index.Count - first);
        if (count <= 0) return [];
        var start = _index[first].Position;
        var stop = first + count < _index.Count ? _index[first + count].Position : _end;
        var bytes = new byte[stop - start];
        _log.Position = start;
        _log.ReadExactly(bytes);
        return Encoding.UTF8.GetString(bytes).Split('\n').Take(count).Select(line =>
        {
            var space = line.IndexOf(' ');
            return new RaftEntry(long.Parse(line.AsSpan(0, space), CultureInfo.InvariantCulture), line[(space + 1)..]);
        }).ToList();
    }

    public void Append(IReadOnlyList<RaftEntry> entries)
    {
        var buffer = new MemoryStream();
        var positions = new List<(long, long)>();
        foreach (var entry in entries)
        {
            positions.Add((entry.Term, _end + buffer.Length));
            buffer.Write(Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{entry.Term} {entry.Data}\n")));
        }

        _log.Position = _end;
        _log.Write(buffer.GetBuffer(), 0, (int)buffer.Length);
        _log.Flush(flushToDisk: true);
        _end += buffer.Length;
        _index.AddRange(positions);
    }

    public void TruncateFrom(long index)
    {
        var keep = (int)Math.Max(0, index - BaseIndex - 1);
        if (keep >= _index.Count) return;
        _end = _index[keep].Position;
        _log.SetLength(_end);
        _log.Flush(flushToDisk: true);
        _index.RemoveRange(keep, _index.Count - keep);
    }

    public void Dispose() => _log.Dispose();
}
