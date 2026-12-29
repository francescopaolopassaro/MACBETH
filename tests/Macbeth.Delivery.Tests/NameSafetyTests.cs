using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

/// <summary>Stream and queue names become directory names, so they must never leave the data directory.</summary>
public sealed class NameSafetyTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-names", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Theory]
    [InlineData("C:")]
    [InlineData("C:escape")]
    [InlineData(".")]
    [InlineData("name.")]
    [InlineData("a*b")]
    public void Names_that_are_not_a_plain_directory_name_are_refused(string name)
    {
        using var broker = new MacbethBroker(_root);
        Assert.Throws<ArgumentException>(() => broker.CreateQueue(name));
        Assert.Throws<ArgumentException>(() => broker.CreateStream(name));
    }

    [Fact]
    public void Names_that_differ_only_in_case_cannot_share_files()
    {
        using var broker = new MacbethBroker(_root);
        broker.CreateQueue("orders");
        Assert.Throws<ArgumentException>(() => broker.CreateQueue("Orders"));
        var stream = broker.CreateStream("all");
        Assert.Throws<ArgumentException>(() => broker.CreateStream("ALL"));
        stream.Commit("billing", 0);
        Assert.Throws<ArgumentException>(() => stream.Commit("Billing", 0));
    }
}
