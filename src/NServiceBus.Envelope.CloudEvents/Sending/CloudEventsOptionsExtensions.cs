// ReSharper disable once CheckNamespace
namespace NServiceBus;

using Envelope.CloudEvents;
using Extensibility;

/// <summary>
/// Spike only, not a supported API. Chooses whether one send, publish, or reply is sent as a JSON structured CloudEvent.
/// </summary>
public static class CloudEventsOptionsExtensions
{
    /// <summary>
    /// Sends this operation as a JSON structured CloudEvent, overriding rules, the endpoint default, and the incoming format.
    /// </summary>
    public static void WrapAsCloudEvent(this ExtendableOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.GetExtensions().Set(WrapOption.Enabled);
    }

    /// <summary>
    /// Sends this operation as a regular NServiceBus message, overriding rules, the endpoint default, and the incoming format.
    /// </summary>
    public static void DoNotWrapAsCloudEvent(this ExtendableOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.GetExtensions().Set(WrapOption.Disabled);
    }
}