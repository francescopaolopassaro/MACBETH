using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Macbeth.Core.State;

/// <summary>
/// Waiting for a lock: the callers of one process are served in the order they came. The store itself is asked again
/// and again, so that a lock that expires, or is released through another server, is noticed.
/// </summary>
public static class LockWaiting
{
    /// <summary>The longest a caller may wait.</summary>
    public static readonly TimeSpan MaxWait = TimeSpan.FromMinutes(1);

    private static readonly TimeSpan Pause = TimeSpan.FromMilliseconds(25);
    private static readonly ConditionalWeakTable<ILockStore, ConcurrentDictionary<(string, string), LinkedList<object>>> Queues = [];

    /// <summary>As <see cref="ILockStore.TryLockAsync"/>, trying for up to <paramref name="wait"/>.</summary>
    public static async Task<long?> LockAsync(this ILockStore store, string tenantId, string name, string owner, TimeSpan ttl, TimeSpan wait,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        var queues = Queues.GetValue(store, _ => new());
        var key = (tenantId, name);
        var ticket = new object();
        LinkedList<object> queue;
        LinkedListNode<object> place;
        while (true)
        {
            queue = queues.GetOrAdd(key, _ => new());
            lock (queue)
            {
                // Removed between the two lines: take the new one.
                if (!queues.TryGetValue(key, out var current) || current != queue) continue;
                place = queue.AddLast(ticket);
                break;
            }
        }

        try
        {
            for (var clock = Stopwatch.StartNew(); ;)
            {
                bool first;
                lock (queue) first = queue.First == place;
                // Only the first in the line asks; a caller that does not wait asks at once, as before.
                if ((first || wait <= TimeSpan.Zero)
                    && await store.TryLockAsync(tenantId, name, owner, ttl, cancellationToken).ConfigureAwait(false) is { } token)
                {
                    return token;
                }

                if (clock.Elapsed >= wait) return null;
                await Task.Delay(Pause, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            lock (queue)
            {
                queue.Remove(place);
                if (queue.Count == 0) queues.TryRemove(new KeyValuePair<(string, string), LinkedList<object>>(key, queue));
            }
        }
    }
}
