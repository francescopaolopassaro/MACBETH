using System.Text.Json;
using Macbeth.Core;
using Macbeth.Core.Security;

namespace Macbeth.Delivery;

/// <summary>
/// Topic permissions changed while the server runs (<see cref="BrokerOptions.Acl"/>). The changes are written to
/// <c>acl.json</c> in the data directory and, in a cluster of .NET nodes, are commands of the replicated log. The rules
/// the list held when the broker was opened are the base they apply to.
/// </summary>
public sealed partial class MacbethBroker
{
    private sealed record AclChange(bool Add, string User, AclAction Action, string TopicFilter, bool Allow);

    private readonly object _aclGate = new();
    private List<AclChange> _aclChanges = [];
    private IReadOnlyList<AclRule> _aclBase = [];

    public TopicAcl? Acl => _options.Acl;

    private string AclFile => Path.Combine(_dataDirectory, "acl.json");

    private void OpenAcl()
    {
        if (Acl is null) return;
        lock (_aclGate)
        {
            _aclBase = Acl.List();
            if (File.Exists(AclFile)) _aclChanges = JsonSerializer.Deserialize<List<AclChange>>(File.ReadAllText(AclFile)) ?? [];
            RebuildAcl();
        }
    }

    /// <summary>Adds a rule and remembers it.</summary>
    public void AddAclRule(AclRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        if (Acl is null) throw new InvalidOperationException("This broker has no ACL.");
        if (!TopicMatcher.IsValidFilter(rule.TopicFilter)) throw new ArgumentException("Invalid topic filter.", nameof(rule));
        if (Replicator is { IsMixed: false })
        {
            Replicate<bool>("acl.add", rule.User, rule.Action.ToString(), rule.TopicFilter, rule.Allow ? "1" : "0");
            return;
        }

        ChangeAcl(new AclChange(true, rule.User, rule.Action, rule.TopicFilter, rule.Allow));
    }

    /// <summary>Removes the rules of a user for an action and filter, and remembers it. False when there was none.</summary>
    public bool RemoveAclRules(string user, AclAction action, string topicFilter)
    {
        if (Acl is null) throw new InvalidOperationException("This broker has no ACL.");
        return Replicator is { IsMixed: false }
            ? Replicate<bool>("acl.remove", user, action.ToString(), topicFilter)
            : ChangeAcl(new AclChange(false, user, action, topicFilter, false));
    }

    private bool ChangeAcl(AclChange change)
    {
        if (Acl is null) return false;
        lock (_aclGate)
        {
            var existed = Acl.List().Any(r => r.User == change.User && r.Action == change.Action && r.TopicFilter == change.TopicFilter);
            // A removal makes what was done before to the same rules irrelevant: the list does not grow for ever.
            if (!change.Add) _aclChanges.RemoveAll(c => c.User == change.User && c.Action == change.Action && c.TopicFilter == change.TopicFilter);
            _aclChanges.Add(change);
            SaveAcl();
            RebuildAcl();
            return existed;
        }
    }

    private void SaveAcl() => PartitionedTopic.WriteAtomic(AclFile, JsonSerializer.Serialize(_aclChanges));

    private void RebuildAcl()
    {
        var rules = _aclBase.ToList();
        foreach (var change in _aclChanges)
        {
            if (change.Add) rules.Add(new AclRule(change.User, change.Action, change.TopicFilter, change.Allow));
            else rules.RemoveAll(r => r.User == change.User && r.Action == change.Action && r.TopicFilter == change.TopicFilter);
        }

        Acl!.Replace(rules);
    }

    private void ExportAcl(List<string> lines)
    {
        lock (_aclGate)
        {
            lines.AddRange(_aclChanges.Select(c => $"AC {(c.Add ? '+' : '-')} {Encode64(c.User)} {c.Action} {Encode64(c.TopicFilter)} {(c.Allow ? '1' : '0')}"));
        }
    }

    private void LoadAcl(IReadOnlyList<string> lines)
    {
        if (Acl is null) return;
        lock (_aclGate)
        {
            _aclChanges = lines.Select(l => l.Split(' ')).Where(f => f[0] == "AC")
                .Select(f => new AclChange(f[1] == "+", Decode64(f[2]), Enum.Parse<AclAction>(f[3]), Decode64(f[4]), f[5] == "1")).ToList();
            SaveAcl();
            RebuildAcl();
        }
    }
}
