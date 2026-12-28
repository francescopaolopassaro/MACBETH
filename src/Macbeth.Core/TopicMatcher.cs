namespace Macbeth.Core;

/// <summary>
/// MQTT-compatible topic validation and matching.
/// <list type="bullet">
/// <item><description><c>+</c> matches exactly one level.</description></item>
/// <item><description><c>#</c> matches zero or more trailing levels and must be the last level.</description></item>
/// <item><description>Topics beginning with <c>$</c> are not matched by a filter whose first level is a wildcard.</description></item>
/// </list>
/// </summary>
public static class TopicMatcher
{
    /// <summary>A concrete topic name: non-empty and without wildcard characters.</summary>
    public static bool IsValidTopicName(string topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return topic.Length > 0 && topic.IndexOfAny(['+', '#', '\0']) < 0;
    }

    /// <summary>A subscription filter: wildcards only as whole levels, <c>#</c> only as the last level.</summary>
    public static bool IsValidFilter(string filter)
    {
        ArgumentNullException.ThrowIfNull(filter);
        if (filter.Length == 0 || filter.Contains('\0'))
        {
            return false;
        }

        var levels = filter.Split('/');
        for (var i = 0; i < levels.Length; i++)
        {
            var level = levels[i];
            if (level == "#")
            {
                if (i != levels.Length - 1)
                {
                    return false;
                }
            }
            else if (level == "+")
            {
                continue;
            }
            else if (level.Contains('+') || level.Contains('#'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Returns true when <paramref name="topic"/> is selected by <paramref name="filter"/>.</summary>
    public static bool Matches(string filter, string topic)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentNullException.ThrowIfNull(topic);

        if (topic.Length > 0 && topic[0] == '$' && filter.Length > 0 && (filter[0] == '+' || filter[0] == '#'))
        {
            return false;
        }

        var filterLevels = filter.Split('/');
        var topicLevels = topic.Split('/');

        for (var i = 0; i < filterLevels.Length; i++)
        {
            var f = filterLevels[i];
            if (f == "#")
            {
                return true;
            }

            if (i >= topicLevels.Length)
            {
                return false;
            }

            if (f != "+" && f != topicLevels[i])
            {
                return false;
            }
        }

        return filterLevels.Length == topicLevels.Length;
    }
}
