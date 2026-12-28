using System.Text.Json.Serialization;
using Macbeth.Core;

namespace Macbeth.Delivery;

/// <summary>Exchange semantics used to match a routing rule against a topic.</summary>
[JsonConverter(typeof(JsonStringEnumConverter))]
public enum ExchangeType
{
    /// <summary>The pattern must equal the topic exactly.</summary>
    Direct,

    /// <summary>The pattern is an MQTT-style filter with <c>+</c> and <c>#</c>.</summary>
    Topic,

    /// <summary>Every topic matches; the pattern is ignored.</summary>
    Fanout,
}

/// <summary>A binding of a stream or queue to an exchange pattern.</summary>
public sealed record RoutingRule(ExchangeType Type, string Pattern)
{
    public bool Matches(string topic) => Type switch
    {
        ExchangeType.Direct => string.Equals(Pattern, topic, StringComparison.Ordinal),
        ExchangeType.Topic => TopicMatcher.Matches(Pattern, topic),
        ExchangeType.Fanout => true,
        _ => false,
    };

    /// <summary>
    /// A consumer with no rules accepts every message. Otherwise it accepts a message when at least one rule matches.
    /// </summary>
    public static bool AnyMatches(IReadOnlyList<RoutingRule> rules, string topic)
    {
        if (rules.Count == 0)
        {
            return true;
        }

        foreach (var rule in rules)
        {
            if (rule.Matches(topic))
            {
                return true;
            }
        }

        return false;
    }
}
