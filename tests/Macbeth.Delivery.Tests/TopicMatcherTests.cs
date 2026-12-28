using Macbeth.Core;

namespace Macbeth.Delivery.Tests;

public sealed class TopicMatcherTests
{
    [Theory]
    [InlineData("a/b/c", "a/b/c", true)]
    [InlineData("a/+/c", "a/xyz/c", true)]
    [InlineData("a/+", "a/b/c", false)]
    [InlineData("a/#", "a", true)]
    [InlineData("a/#", "a/b/c", true)]
    [InlineData("#", "anything/at/all", true)]
    [InlineData("+/b", "a/b", true)]
    [InlineData("a/b", "a/b/c", false)]
    [InlineData("#", "$SYS/broker", false)]
    [InlineData("+/broker", "$SYS/broker", false)]
    [InlineData("$SYS/#", "$SYS/broker", true)]
    public void Matches_follows_mqtt_rules(string filter, string topic, bool expected)
    {
        Assert.Equal(expected, TopicMatcher.Matches(filter, topic));
    }

    [Theory]
    [InlineData("a/b/c", true)]
    [InlineData("a/+/c", true)]
    [InlineData("a/#", true)]
    [InlineData("#", true)]
    [InlineData("a/#/c", false)]
    [InlineData("a/b+/c", false)]
    [InlineData("", false)]
    public void IsValidFilter_rejects_misplaced_wildcards(string filter, bool expected)
    {
        Assert.Equal(expected, TopicMatcher.IsValidFilter(filter));
    }

    [Theory]
    [InlineData("a/b/c", true)]
    [InlineData("a/+", false)]
    [InlineData("", false)]
    public void IsValidTopicName_forbids_wildcards(string topic, bool expected)
    {
        Assert.Equal(expected, TopicMatcher.IsValidTopicName(topic));
    }
}
