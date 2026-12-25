namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;
using Transport;

// A producer that cannot put a .NET type name into the CloudEvents type attribute carries the assembly
// qualified name in a cloudEvents: application property instead.
public class When_amqp_binary_message_carries_message_type_in_cloud_events_property : NServiceBusAcceptanceTest
{
    // The message carries only the second name, so the handler has to try each one in order.
    static readonly string[] MessageTypeAttributes = ["topic", "fullyqualifiedtype"];

    [Test]
    public async Task The_cloud_events_property_selects_the_message_type()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(b => b.When(s => s.SendLocal(new OrderPlaced { OrderId = "42" })))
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
                c.Pipeline.Register(new CloudEventsHeadersBehavior(), "Replaces NServiceBus headers with the CloudEvents AMQP binary properties");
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
            headers[Headers.ContentType] = "application/json; charset=utf-8";
            headers["cloudEvents:specversion"] = "1.0";
            headers["cloudEvents:type"] = "com.example.orderplaced";
            headers["cloudEvents:source"] = "/acceptance-tests";
            headers["cloudEvents:id"] = Guid.NewGuid().ToString();
            headers["cloudEvents:fullyqualifiedtype"] = typeof(OrderPlaced).AssemblyQualifiedName;

            return next(context);
        }
    }

    public class OrderPlaced : IMessage
    {
        public string OrderId { get; set; }
    }
}
