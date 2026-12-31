using System.Text.Json.Serialization;

namespace Macbeth.Core.Security;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum AclAction
{
    Publish,
    Subscribe,
}

/// <summary>
/// One ACL entry. <see cref="TopicFilter"/> is an MQTT-style filter. For publish it is matched against the topic;
/// for subscribe the requested filter must equal it, or the rule must be "#" (a simplified containment check).
/// </summary>
public sealed record AclRule(string User, AclAction Action, string TopicFilter, bool Allow);

/// <summary>
/// Topic access control list. Rules are evaluated in insertion order and the first match wins.
/// When no rule matches, the request is allowed unless <see cref="DefaultAllow"/> is false.
/// </summary>
public sealed class TopicAcl
{
    private readonly List<AclRule> _rules = [];
    private readonly object _gate = new();

    public TopicAcl(bool defaultAllow = true)
    {
        DefaultAllow = defaultAllow;
    }

    public bool DefaultAllow { get; }

    public void Add(AclRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        if (!TopicMatcher.IsValidFilter(rule.TopicFilter))
        {
            throw new ArgumentException("Invalid topic filter.", nameof(rule));
        }

        lock (_gate)
        {
            _rules.Add(rule);
        }
    }

    public bool Remove(string user, AclAction action, string topicFilter)
    {
        lock (_gate)
        {
            return _rules.RemoveAll(r => r.User == user && r.Action == action && r.TopicFilter == topicFilter) > 0;
        }
    }

    /// <summary>Puts these rules, in this order, in place of the ones held: at no moment is the list half done.</summary>
    public void Replace(IEnumerable<AclRule> rules)
    {
        var next = rules.ToList();
        lock (_gate)
        {
            _rules.Clear();
            _rules.AddRange(next);
        }
    }

    public IReadOnlyList<AclRule> List()
    {
        lock (_gate)
        {
            return _rules.ToList();
        }
    }

    /// <summary>
    /// Whether a rule allows this concrete name: the first rule of the user for the action whose filter matches it
    /// decides, and with none the answer is no, whatever <see cref="DefaultAllow"/> says.
    /// </summary>
    public bool IsGranted(string user, AclAction action, string name)
    {
        lock (_gate)
        {
            return _rules.FirstOrDefault(r => r.User == user && r.Action == action && TopicMatcher.Matches(r.TopicFilter, name)) is { Allow: true };
        }
    }

    public bool IsAllowed(string? user, AclAction action, string topicOrFilter)
    {
        lock (_gate)
        {
            foreach (var rule in _rules)
            {
                if (rule.User != (user ?? string.Empty) || rule.Action != action)
                {
                    continue;
                }

                var matched = action == AclAction.Publish
                    ? TopicMatcher.Matches(rule.TopicFilter, topicOrFilter)
                    : rule.TopicFilter == "#" || rule.TopicFilter == topicOrFilter;

                if (matched)
                {
                    return rule.Allow;
                }
            }
        }

        return DefaultAllow;
    }
}
