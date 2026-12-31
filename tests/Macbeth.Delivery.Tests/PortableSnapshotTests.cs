using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

namespace Macbeth.Delivery.Tests;

/// <summary>What a portable node of a mixed cluster gives a node that fell behind.</summary>
public sealed class PortableSnapshotTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "macbeth-portable", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private MacbethBroker Broker(string name) => new(Path.Combine(_dir, name), new BrokerOptions { Replicated = true, Portable = true });

    [Fact]
    public void A_retained_message_keeps_its_properties_through_a_snapshot()
    {
        // Content type "text/plain", as MQTT 5 puts it on the wire.
        byte[] properties = [0x03, 0x00, 0x0A, .. Encoding.ASCII.GetBytes("text/plain")];
        List<string> snapshot;
        using (var from = Broker("from"))
        {
            from.LoadState(["RM 1 " + B64("a/b") + " - " + B64("kept") + " " + Convert.ToBase64String(properties)]);
            Assert.Equal(properties, Assert.Single(from.GetRetained("#")).Properties.ToArray());
            snapshot = from.ExportState();
        }

        using var to = Broker("to");
        to.LoadState(snapshot);
        Assert.Equal(properties, Assert.Single(to.GetRetained("#")).Properties.ToArray());
    }

    private static string B64(string text) => Convert.ToBase64String(Encoding.UTF8.GetBytes(text));
}
