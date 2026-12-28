using System.Text;
using Macbeth.Core;
using Macbeth.Core.State;
using Macbeth.Delivery;

namespace Macbeth.Iot;

/// <summary>
/// Cloud side of the device integration. It keeps presence and shadows up to date and sends commands and desired state.
/// Telemetry needs no extra code: device publishes are already appended to the log and can be read by streams or queues.
/// </summary>
public sealed class IotGateway : IDisposable
{
    private readonly MacbethBroker _broker;
    private readonly IPresenceStore _presence;
    private readonly IDeviceShadowStore _shadows;
    private readonly TimeSpan _presenceTtl;

    public IotGateway(MacbethBroker broker, IPresenceStore presence, IDeviceShadowStore shadows, TimeSpan? presenceTtl = null)
    {
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _presence = presence ?? throw new ArgumentNullException(nameof(presence));
        _shadows = shadows ?? throw new ArgumentNullException(nameof(shadows));
        _presenceTtl = presenceTtl ?? TimeSpan.FromMinutes(2);
        _broker.MessagePublished += OnPublished;
    }

    /// <summary>Sends a one-off command to a device. Returns the log offset.</summary>
    public long SendCommand(string tenant, string device, string json) =>
        _broker.Publish(Envelope(IotTopics.Commands(tenant, device), json, device));

    /// <summary>Stores the desired state and publishes it retained, so a device receives it when it reconnects.</summary>
    public async Task<DeviceShadow> SetDesiredAsync(string tenant, string device, string json, CancellationToken cancellationToken = default)
    {
        var shadow = await _shadows.UpdateDesiredAsync(tenant, device, json, cancellationToken).ConfigureAwait(false);
        _broker.Publish(Envelope(IotTopics.ShadowDesired(tenant, device), json, device), retain: true);
        return shadow;
    }

    /// <summary>Stores the reported state reported by a device.</summary>
    public Task<DeviceShadow> ReportAsync(string tenant, string device, string json, CancellationToken cancellationToken = default) =>
        _shadows.UpdateReportedAsync(tenant, device, json, cancellationToken);

    public Task<DeviceShadow?> GetShadowAsync(string tenant, string device, CancellationToken cancellationToken = default) =>
        _shadows.GetAsync(tenant, device, cancellationToken);

    public Task<bool> IsOnlineAsync(string tenant, string device, CancellationToken cancellationToken = default) =>
        _presence.IsOnlineAsync(tenant, device, cancellationToken);

    /// <summary>Applies a status message: "online" refreshes presence, anything else clears it.</summary>
    public async Task ApplyStatusAsync(string tenant, string device, string status, CancellationToken cancellationToken = default)
    {
        if (string.Equals(status, "online", StringComparison.OrdinalIgnoreCase))
        {
            await _presence.SetOnlineAsync(tenant, device, _presenceTtl, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await _presence.SetOfflineAsync(tenant, device, cancellationToken).ConfigureAwait(false);
        }
    }

    public void Dispose()
    {
        _broker.MessagePublished -= OnPublished;
    }

    /// <summary>Presence follows the status topic automatically, including last-will ("offline") messages.</summary>
    private void OnPublished(MessageEnvelope message)
    {
        if (!IotTopics.TryParseStatus(message.Topic, out var tenant, out var device))
        {
            return;
        }

        var status = Encoding.UTF8.GetString(message.Payload.Span);
        // Fire-and-forget on a background thread: the broker must not block on presence storage.
        _ = Task.Run(() => ApplyStatusAsync(tenant, device, status));
    }

    private static MessageEnvelope Envelope(string topic, string json, string key) =>
        new(topic, Encoding.UTF8.GetBytes(json), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), key);
}
