namespace NServiceBus.AcceptanceTests.Sending;

using System.Collections.Concurrent;
using AcceptanceTesting;
using NServiceBus.Envelope.CloudEvents;
using NServiceBus.Pipeline;
using NServiceBus.Routing;
using NServiceBus.Transport;

public record DispatchedOperation(string Endpoint, string Destination, string MessageId, Dictionary<string, string> Headers, byte[] Body, DispatchProperties Properties)
{
    public bool IsWrapped => Headers.TryGetValue(NServiceBus.Headers.ContentType, out var contentType) && contentType == "application/cloudevents+json";
}

public class SendingSpikeContext : ScenarioContext
{
    public ConcurrentQueue<DispatchedOperation> Dispatched { get; } = new();
}

// Records every operation that reaches the dispatch stage, including batched, immediate, audit, recoverability, and outbox replays.
class RecordDispatchedOperations(SendingSpikeContext testContext, string endpoint) : Behavior<IDispatchContext>
{
    public override Task Invoke(IDispatchContext context, Func<Task> next)
    {
        foreach (var operation in context.Operations)
        {
            var destination = operation.AddressTag switch
            {
                UnicastAddressTag unicast => unicast.Destination,
                MulticastAddressTag multicast => "multicast:" + multicast.MessageType.FullName,
                _ => "unknown"
            };
            testContext.Dispatched.Enqueue(new DispatchedOperation(endpoint, destination, operation.Message.MessageId,
                new Dictionary<string, string>(operation.Message.Headers), operation.Message.Body.ToArray(), new DispatchProperties(operation.Properties)));
        }

        return next();
    }
}

static class SendingSpikeExtensions
{
    extension(EndpointConfiguration configuration)
    {
        public CloudEventsSendingConfiguration EnableCloudEventsSending() => configuration.GetCloudEventsConfiguration().EnableSending();

        public void RecordDispatchedOperations(SendingSpikeContext context, string endpoint) =>
            configuration.Pipeline.Register(new RecordDispatchedOperations(context, endpoint), "Records dispatched operations for the spike tests");
    }
}

// Registers a routing-stage behavior that runs after the CloudEvents wrapper.
class AfterWrapperStep : RegisterStep
{
    public AfterWrapperStep(string stepId, Type behaviorType, Func<IServiceProvider, IBehavior> factory)
        : base(stepId, behaviorType, "Runs after the CloudEvents wrapper", factory) => InsertAfter("CloudEventsStructuredWrapper");
}