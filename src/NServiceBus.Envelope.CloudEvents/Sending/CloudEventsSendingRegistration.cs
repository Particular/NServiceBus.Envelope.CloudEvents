namespace NServiceBus.Envelope.CloudEvents;

using Features;
using Microsoft.Extensions.DependencyInjection;
using Pipeline;
using Transport;

static class CloudEventsSendingRegistration
{
    public static void Register(FeatureConfigurationContext context, CloudEventsSendingConfiguration sending)
    {
        context.Pipeline.Register(new DecisionStep(sending));
        context.Pipeline.Register("CloudEventsReplyInIncomingFormat", new ReplyInIncomingFormatBehavior(), "Replies in the CloudEvents format of the incoming message");

        var isSendOnly = context.Settings.GetOrDefault<bool>("Endpoint.SendOnly");
        var localQueue = isSendOnly ? null : context.LocalQueueAddress();
        var endpointName = context.Settings.EndpointName();
        context.Pipeline.Register(new WrapperStep(sending, sp => sending.Source
            ?? (localQueue is null ? endpointName : sp.GetRequiredService<ITransportAddressResolver>().ToTransportAddress(localQueue))));
    }

    sealed class DecisionStep : RegisterStep
    {
        public DecisionStep(CloudEventsSendingConfiguration sending)
            : base("CloudEventsRecordWrapDecision", typeof(RecordWrapDecisionBehavior), "Records whether the outgoing message is sent as a CloudEvent", _ => new RecordWrapDecisionBehavior(sending))
            => InsertAfterIfExists("MutateOutgoingTransportMessage");
    }

    // Core cannot order this step after every other routing-stage behavior; it can only follow the steps it names.
    sealed class WrapperStep : RegisterStep
    {
        public WrapperStep(CloudEventsSendingConfiguration sending, Func<IServiceProvider, string> source)
            : base(CloudEventStructuredWrapperBehavior.StepId, typeof(CloudEventStructuredWrapperBehavior), "Wraps the outgoing message in a JSON structured CloudEvent", sp => new CloudEventStructuredWrapperBehavior(sending, source(sp)))
        {
            InsertAfter("AttachSenderRelatedInfoOnMessageBehavior");
            InsertAfterIfExists("NativeMessageCustomizationBehavior");
        }
    }
}