namespace NServiceBus.Envelope.CloudEvents;

using Features;

/// <summary>
/// Unwrapper for Google Cloud Pub/Sub Binary cloud events envelopes.
/// </summary>
public class CloudEventPubSubBinaryEnvelopeUnwrapper : EnvelopeUnwrapper
{
    internal override void RegisterUnwrapper(FeatureConfigurationContext context, Action<object> unwrapperDiagnosticWriter)
    {
        RegisterUnwrapper<CloudEventPubSubBinaryEnvelopeHandler>(context);
        unwrapperDiagnosticWriter(new { EnvelopeHandler = typeof(CloudEventPubSubBinaryEnvelopeHandler) });
    }
}
