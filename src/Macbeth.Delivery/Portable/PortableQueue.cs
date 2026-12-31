namespace Macbeth.Delivery;

/// <summary>
/// The work queue of a cluster that mixes .NET and Rust nodes: a port of <c>macbeth-core::queue::WorkQueue</c>.
/// Every node applies the same commands, so each method must do exactly what the Rust one does, in the same order:
/// change both together. It holds its own copy of each message and is rebuilt from the replicated log.
/// </summary>
internal sealed class PortableQueue(int maxDeliveries, long leaseMs)
{
    internal sealed record Message(ulong Offset, string Topic, byte[] Payload, int Priority, string? Key = null, long BornMs = 0);

    internal sealed record Held(string Token, Message Message, int Attempt, long ExpiresAtMs);

    private const long ThirtyDaysMs = 30L * 24 * 3600 * 1000;

    private readonly List<Message> _ready = [];
    private readonly List<(long VisibleAtMs, Message Message, int Attempts)> _delayed = [];
    private readonly Dictionary<string, Held> _leased = new(StringComparer.Ordinal);
    private readonly Dictionary<ulong, int> _attempts = [];
    private readonly List<Message> _dead = [];
    private readonly Dictionary<ulong, long> _enqueuedAt = [];
    private List<Message> _died = [];
    private ulong _nextOffset;
    private ulong _tokenSequence;

    public int MaxDeliveries { get; set; } = maxDeliveries;
    public long LeaseMs { get; set; } = leaseMs;
    public long? TtlMs { get; set; }
    public int? MaxLength { get; set; }

    /// <summary>A full queue refuses what is put into it instead of dead-lettering its oldest.</summary>
    public bool RejectWhenFull { get; set; }

    public bool IsFull => RejectWhenFull && _ready.Count >= MaxLength;

    /// <summary>The length limit as it is written in commands and snapshots: <c>!n</c> refuses, <c>n</c> drops.</summary>
    public void SetLength(string field)
    {
        RejectWhenFull = field.StartsWith('!');
        MaxLength = int.TryParse(field.AsSpan(RejectWhenFull ? 1 : 0), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var n) ? n : null;
        if (MaxLength is null) RejectWhenFull = false;
    }

    /// <summary>Takes a new length limit and applies it.</summary>
    public void Shorten() => Trim();

    /// <summary>Kept with the queue for whoever serves it (the AMQP server).</summary>
    public string? ClientData { get; set; }

    /// <summary>Published a copy of each dead letter, when set.</summary>
    public string? DeadLetterTopic { get; set; }

    public int Ready => _ready.Count;
    public int Delayed => _delayed.Count;
    public int Leased => _leased.Count;
    public IReadOnlyList<Message> Dead => _dead;

    /// <summary>The messages that became dead since the last call, in order.</summary>
    public List<Message> TakeDied()
    {
        var died = _died;
        _died = [];
        return died;
    }

    private void Die(Message message)
    {
        _attempts.Remove(message.Offset);
        _enqueuedAt.Remove(message.Offset);
        _died.Add(message);
        _dead.Add(message);
    }

    private void Trim()
    {
        if (RejectWhenFull || MaxLength is not { } max) return;
        while (_ready.Count > max)
        {
            var at = 0;
            for (var i = 1; i < _ready.Count; i++)
            {
                var (m, best) = (_ready[i], _ready[at]);
                if (m.Priority < best.Priority || (m.Priority == best.Priority && m.Offset < best.Offset)) at = i;
            }

            var message = _ready[at];
            _ready.RemoveAt(at);
            Die(message);
        }
    }

    public ulong Enqueue(long now, string topic, byte[] payload, int priority, string? key = null)
    {
        var offset = _nextOffset++;
        _enqueuedAt[offset] = now;
        _ready.Add(new Message(offset, topic, payload, Math.Min(priority, 9), key, now));
        Trim();
        return offset;
    }

    private void ExpireReady(long now)
    {
        if (TtlMs is not { } ttl) return;
        var kept = new List<Message>(_ready.Count);
        foreach (var message in _ready)
        {
            if (now - _enqueuedAt.GetValueOrDefault(message.Offset, now) > ttl) Die(message);
            else kept.Add(message);
        }

        _ready.Clear();
        _ready.AddRange(kept);
    }

    private void Promote(long now)
    {
        ExpireReady(now);
        // Latest first, as each goes to the front.
        foreach (var held in _leased.Values.Where(l => l.ExpiresAtMs <= now).OrderByDescending(l => l.Message.Offset).ToList())
        {
            _leased.Remove(held.Token);
            if (held.Attempt >= MaxDeliveries) Die(held.Message);
            else _ready.Insert(0, held.Message);
        }

        for (var i = 0; i < _delayed.Count;)
        {
            if (_delayed[i].VisibleAtMs <= now)
            {
                _ready.Add(_delayed[i].Message);
                _delayed.RemoveAt(i);
            }
            else i++;
        }

        Trim();
    }

    /// <summary>Leases up to <paramref name="max"/> messages; with 0 it only does what is due.</summary>
    public List<Held> Dequeue(long now, int max, long lease)
    {
        Promote(now);
        var result = new List<Held>();
        while (result.Count < max && _ready.Count > 0)
        {
            var best = 0;
            for (var i = 1; i < _ready.Count; i++)
            {
                if (_ready[i].Priority > _ready[best].Priority) best = i;
            }

            var message = _ready[best];
            _ready.RemoveAt(best);
            var attempt = _attempts.GetValueOrDefault(message.Offset) + 1;
            if (attempt > MaxDeliveries)
            {
                Die(message);
                continue;
            }

            _attempts[message.Offset] = attempt;
            var token = string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{message.Offset:x}-{++_tokenSequence}");
            var held = new Held(token, message, attempt, lease > long.MaxValue - now ? long.MaxValue : now + lease);
            _leased[token] = held;
            result.Add(held);
        }

        return result;
    }

    public bool Ack(string token)
    {
        if (!_leased.Remove(token, out var held)) return false;
        _attempts.Remove(held.Message.Offset);
        _enqueuedAt.Remove(held.Message.Offset);
        return true;
    }

    public bool Nack(long now, string token, long delayMs)
    {
        if (!_leased.Remove(token, out var held)) return false;
        if (held.Attempt >= MaxDeliveries) Die(held.Message);
        else if (delayMs == 0) _ready.Insert(0, held.Message);
        else _delayed.Add((now + delayMs, held.Message, held.Attempt));
        return true;
    }

    public bool Reject(string token)
    {
        if (!_leased.Remove(token, out var held)) return false;
        Die(held.Message);
        return true;
    }

    public int Purge()
    {
        var gone = _ready.Concat(_delayed.Select(d => d.Message)).ToList();
        _ready.Clear();
        _delayed.Clear();
        foreach (var message in gone)
        {
            _attempts.Remove(message.Offset);
            _enqueuedAt.Remove(message.Offset);
        }

        return gone.Count;
    }

    public int Replay(int max)
    {
        var moved = _dead.Take(Math.Max(0, max)).ToList();
        _dead.RemoveRange(0, moved.Count);
        foreach (var message in moved) _attempts.Remove(message.Offset);
        _ready.InsertRange(0, moved);
        return moved.Count;
    }

    public void DropDead(IReadOnlySet<ulong> offsets) => _dead.RemoveAll(m => offsets.Contains(m.Offset));

    public int ReleaseHeld(long now)
    {
        var held = _leased.Values.Where(l => l.ExpiresAtMs > now + ThirtyDaysMs).OrderByDescending(l => l.Message.Offset).ToList();
        foreach (var lease in held) Nack(now, lease.Token, 0);
        return held.Count;
    }

    public bool HasDue(long now) =>
        _ready.Count > 0 || _delayed.Any(d => d.VisibleAtMs <= now) || _leased.Values.Any(l => l.ExpiresAtMs <= now);

    public bool ExpiryDue(long now) =>
        _delayed.Any(d => d.VisibleAtMs <= now) || _leased.Values.Any(l => l.ExpiresAtMs <= now) || _ready.Count > MaxLength
        || (TtlMs is { } ttl && _ready.Any(m => _enqueuedAt.TryGetValue(m.Offset, out var at) && now - at > ttl));

    // ---- taking over a queue made without Portable ----

    private void Track(Message m, int attempts)
    {
        if (attempts > 0) _attempts[m.Offset] = attempts;
        _enqueuedAt[m.Offset] = m.BornMs;
    }

    public void RestoreReady(Message m, int attempts)
    {
        Track(m, attempts);
        _ready.Add(m);
    }

    public void RestoreDelayed(Message m, long visibleAtMs, int attempts)
    {
        Track(m, attempts);
        _delayed.Add((visibleAtMs, m, attempts));
    }

    public void RestoreLeased(Message m, string token, int attempt, long expiresAtMs)
    {
        Track(m, attempt);
        _leased[token] = new Held(token, m, attempt, expiresAtMs);
    }

    public void RestoreDead(Message m) => _dead.Add(m);

    public void Continue(ulong nextOffset, ulong tokenSequence) => (_nextOffset, _tokenSequence) = (nextOffset, tokenSequence);

    // ---- snapshot lines, the format of the Rust server ----

    private static string Base64(string text) => Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(text));

    private static string Text(string base64) => System.Text.Encoding.UTF8.GetString(Convert.FromBase64String(base64));

    private static string Fields(Message m) =>
        FormattableString.Invariant($"{m.Offset} {m.Priority} {Base64(m.Topic)} {Convert.ToBase64String(m.Payload)} {m.BornMs} {(m.Key is null ? "-" : Base64(m.Key))}");

    // Snapshots of version 0.1.0 end after the payload.
    private static Message Read(string[] f, int i) => new(Number<ulong>(f[i]), Text(f[i + 2]), Convert.FromBase64String(f[i + 3]), Number<int>(f[i + 1]),
        f.Length > i + 5 && f[i + 5] != "-" ? Text(f[i + 5]) : null, f.Length > i + 4 ? Number<long>(f[i + 4]) : 0);

    private static T Number<T>(string text) where T : System.Numerics.INumber<T> => T.Parse(text, System.Globalization.CultureInfo.InvariantCulture);

    public void Export(string name, List<string> lines)
    {
        lines.Add(FormattableString.Invariant(
            $"RQ {name} {MaxDeliveries} {LeaseMs} {_nextOffset} {_tokenSequence} {TtlMs?.ToString() ?? "-"} {(DeadLetterTopic is null ? "-" : Base64(DeadLetterTopic))} {(RejectWhenFull ? "!" : "")}{MaxLength?.ToString() ?? "-"}"));
        if (ClientData is not null) lines.Add($"RC {name} {Base64(ClientData)}");
        lines.AddRange(_ready.Select(m => $"RR {name} {Fields(m)}"));
        lines.AddRange(_delayed.Select(d => FormattableString.Invariant($"RY {name} {d.VisibleAtMs} {d.Attempts} {Fields(d.Message)}")));
        lines.AddRange(_leased.Values.OrderBy(l => l.Message.Offset)
            .Select(l => FormattableString.Invariant($"RL {name} {l.Token} {l.ExpiresAtMs} {l.Attempt} {Fields(l.Message)}")));
        lines.AddRange(_dead.Select(m => $"RZ {name} {Fields(m)}"));
        lines.AddRange(_attempts.OrderBy(a => a.Key).Select(a => FormattableString.Invariant($"RA {name} {a.Key} {a.Value}")));
        lines.AddRange(_enqueuedAt.OrderBy(a => a.Key).Select(a => FormattableString.Invariant($"RN {name} {a.Key} {a.Value}")));
    }

    /// <summary>A queue from its <c>RQ</c> line.</summary>
    public static PortableQueue Create(string[] f)
    {
        var queue = new PortableQueue(Number<int>(f[2]), Number<long>(f[3]))
        {
            TtlMs = f[6] == "-" ? null : Number<long>(f[6]),
            DeadLetterTopic = f[7] == "-" ? null : Text(f[7]),
        };
        if (f.Length > 8) queue.SetLength(f[8]);
        queue._nextOffset = Number<ulong>(f[4]);
        queue._tokenSequence = Number<ulong>(f[5]);
        return queue;
    }

    /// <summary>One of the lines that follow the <c>RQ</c> line.</summary>
    public void Import(string[] f)
    {
        switch (f[0])
        {
            case "RC": ClientData = Text(f[2]); break;
            case "RR": _ready.Add(Read(f, 2)); break;
            case "RY": _delayed.Add((Number<long>(f[2]), Read(f, 4), Number<int>(f[3]))); break;
            case "RL": _leased[f[2]] = new Held(f[2], Read(f, 5), Number<int>(f[4]), Number<long>(f[3])); break;
            case "RZ": _dead.Add(Read(f, 2)); break;
            case "RA": _attempts[Number<ulong>(f[2])] = Number<int>(f[3]); break;
            case "RN": _enqueuedAt[Number<ulong>(f[2])] = Number<long>(f[3]); break;
            default: throw new InvalidDataException("Bad snapshot.");
        }
    }
}
