using System.Text;
using Macbeth.Core.Security;
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;
using Macbeth.Sdk;

namespace Macbeth.Integration.Tests;

public sealed class TenantAclTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "macbeth-tenant-acl", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public async Task Tenant_user_cannot_read_or_write_another_tenants_topics()
    {
        using var broker = new MacbethBroker(_root);
        var acl = new TopicAcl(defaultAllow: false);
        acl.Add(new AclRule("acme", AclAction.Publish, "tenants/acme/#", true));
        acl.Add(new AclRule("acme", AclAction.Subscribe, "tenants/acme/#", true));
        acl.Add(new AclRule("globex", AclAction.Publish, "tenants/globex/#", true));
        acl.Add(new AclRule("globex", AclAction.Subscribe, "tenants/globex/#", true));

        await using var server = new MqttServer(broker, new MqttServerOptions
        {
            Port = 0,
            IpAddress = "127.0.0.1",
            Acl = acl,
            Users = new Dictionary<string, string>
            {
                ["acme"] = PasswordHasher.Hash("acme-secret-1"),
                ["globex"] = PasswordHasher.Hash("globex-secret-2"),
            },
        });
        await server.StartAsync();
        var host = "127.0.0.1";
        var port = server.LocalPort;

        // 1. A wrong password is refused.
        await using (var intruder = new MqttClient())
        {
            await Assert.ThrowsAnyAsync<Exception>(() => intruder.ConnectAsync(host, port, "intruder", "acme", "wrong"));
        }

        // 2. Through the SDK, each tenant only sees its own messages, even on a wide filter.
        var acmeSeen = new List<string>();
        var acmeDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var acme = await MacbethConnection.ConnectAsync($"mqtt://acme:acme-secret-1@{host}:{port}", "billing", "acme-1", tenant: "acme");
        await using var globex = await MacbethConnection.ConnectAsync($"mqtt://globex:globex-secret-2@{host}:{port}", "billing", "globex-1", tenant: "globex");
        await acme.SubscribeAsync("#", m => { lock (acmeSeen) acmeSeen.Add(m.Topic); acmeDone.TrySetResult(); return Task.CompletedTask; });
        await globex.PublishAsync("invoices/secret", "globex-only");
        await acme.PublishAsync("invoices/own", "acme-only");
        await acmeDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Task.Delay(300);
        lock (acmeSeen) { Assert.Contains("invoices/own", acmeSeen); Assert.DoesNotContain("invoices/secret", acmeSeen); }

        // 3. A raw MQTT client logged in as acme cannot subscribe to globex's space.
        await using var raw = new MqttClient();
        await raw.ConnectAsync(host, port, "raw-acme", "acme", "acme-secret-1");
        await Assert.ThrowsAnyAsync<Exception>(() => raw.SubscribeAsync("tenants/globex/#", qos: 0));

        // 4. A raw publish by acme into globex's space is not stored.
        await raw.PublishAsync("tenants/globex/invoices/leak", Encoding.UTF8.GetBytes("leak"), qos: 0, retain: true);
        await Task.Delay(300);
        Assert.Empty(broker.GetRetained("tenants/globex/invoices/leak"));
    }
}
