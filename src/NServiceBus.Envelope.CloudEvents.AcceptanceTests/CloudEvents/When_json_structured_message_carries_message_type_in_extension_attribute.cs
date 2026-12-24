namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;
using Transport;

// A producer such as Dapr cannot put a .NET type name into the CloudEvents type attribute, so it carries
// the assembly qualified name in an extension attribute instead.
public class When_json_structured_message_carries_message_type_in_extension_attribute : NServiceBusAcceptanceTest
{
    // The envelope carries only the second name, so the handler has to try each one in order.
    static readonly string[] MessageTypeAttributes = ["topic", "fullyqualifiedtype"];

    [Test]
    public async Task The_extension_attribute_selects_the_message_type()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(b => b.When(s => s.SendLocal(new CloudEvent
            {
                SpecVersion = "1.0",
                Type = "com.example.orderplaced",
                Source = "/acceptance-tests",
                Id = Guid.NewGuid().ToString(),
                FullyQualifiedType = typeof(OrderPlaced).AssemblyQualifiedName,
                Data = new OrderPlaced { OrderId = "42" }
            })))
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.EnclosedMessageTypes, Is.EqualTo(typeof(OrderPlaced).AssemblyQualifiedName));
            Assert.That(context.OrderId, Is.EqualTo("42"));
        }
    }

    public class Context : ScenarioContext
    {
        public string EnclosedMessageTypes { get; set; }
        public string OrderId { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                c.GetCloudEventsConfiguration().MessageTypeAttributes = MessageTypeAttributes;
                c.Pipeline.Register(new CloudEventsHeadersBehavior(), "Replaces NServiceBus headers with the CloudEvents content type");
            });

        [Handler]
        public class OrderPlacedHandler(Context testContext) : IHandleMessages<OrderPlaced>
        {
            public Task Handle(OrderPlaced message, IMessageHandlerContext context)
            {
                testContext.EnclosedMessageTypes = context.MessageHeaders[Headers.EnclosedMessageTypes];
                testContext.OrderId = message.OrderId;
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    class CloudEventsHeadersBehavior : IBehavior<IDispatchContext, IDispatchContext>
    {
        // The custom serializer is required to ensure the outgoing message contains
        // only the specific CloudEvents required headers and not the NServiceBus ones.
        public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
        {
            OutgoingMessage outgoingMessage = context.Operations.First().Message;

            Dictionary<string, string> headers = outgoingMessage.Headers;
            headers.Clear();
            headers[Headers.ContentType] = "application/cloudevents+json; charset=utf-8";

            return next(context);
        }
    }

    public class CloudEvent : IMessage
    {
        public string SpecVersion { get; set; }
        public string Type { get; set; }
        public string Source { get; set; }
        public string Id { get; set; }
        public string FullyQualifiedType { get; set; }
        public OrderPlaced Data { get; set; }
    }

    public class OrderPlaced : IMessage
    {
        public string OrderId { get; set; }
    }
}
