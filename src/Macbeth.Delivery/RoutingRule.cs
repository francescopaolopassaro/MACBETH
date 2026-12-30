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

    /// <summary>The routing key is a list of headers (<c>k=v,k2=v2</c>); the pattern asks for <c>all,…</c> or <c>any,…</c> of them.</summary>
    Headers,

    /// <summary>The AMQP topic exchange: words separated by dots, <c>*</c> for one word, <c>#</c> for any number.</summary>
    Words,
}

/// <summary>A binding of a stream or queue to an exchange pattern.</summary>
public sealed record RoutingRule(ExchangeType Type, string Pattern)
{
    public bool Matches(string topic) => Type switch
    {
        ExchangeType.Direct => string.Equals(Pattern, topic, StringComparison.Ordinal),
        ExchangeType.Topic => TopicMatcher.Matches(Pattern, topic),
        ExchangeType.Fanout => true,
        ExchangeType.Headers => HeadersMatch(Pattern, topic),
        ExchangeType.Words => WordsMatch(Pattern.Split('.'), topic.Split('.')),
        _ => false,
    };

    /// <summary>Linear in the two lengths: no pattern can make it slow.</summary>
    private static bool WordsMatch(string[] pattern, string[] words)
    {
        // reached[i]: the pattern so far matches the first i words.
        var reached = new bool[words.Length + 1];
        reached[0] = true;
        foreach (var part in pattern)
        {
            if (part == "#")
            {
                for (var i = 1; i <= words.Length; i++) reached[i] |= reached[i - 1];
                continue;
            }

            for (var i = words.Length; i >= 1; i--) reached[i] = reached[i - 1] && (part == "*" || part == words[i - 1]);
            reached[0] = false;
        }

        return reached[words.Length];
    }

    internal static bool IsHeadersPattern(string pattern) =>
        pattern.Split(',') is [("all" or "any"), .. var pairs] && pairs.Length > 0 && pairs.All(p => p.IndexOf('=') > 0);

    private static bool HeadersMatch(string pattern, string headers)
    {
        if (!IsHeadersPattern(pattern)) return false;
        var parts = pattern.Split(',');
        var present = headers.Split(',').ToHashSet(StringComparer.Ordinal);
        return parts[0] == "all" ? parts.Skip(1).All(present.Contains) : parts.Skip(1).Any(present.Contains);
    }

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
