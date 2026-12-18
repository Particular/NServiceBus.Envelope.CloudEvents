namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NUnit.Framework;

public class When_regular_message_with_type_property_received_in_json_structured_permissive_mode : NServiceBusAcceptanceTest
{
    [Test]
    public async Task The_regular_message_is_handled_as_a_regular_message()
    {
        var message = new SampleMessage
        {
            Type = "SomeType",
            Id = "not-a-cloud-event-id"
        };

        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(g => g.When(b => b.SendLocal(message)))
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Handled, Is.True, "The handler should run");
            Assert.That(context.Type, Is.EqualTo(message.Type));
            Assert.That(context.EnclosedMessageTypes, Does.Contain(typeof(SampleMessage).FullName));
            Assert.That(context.MessageId, Is.Not.EqualTo(message.Id),
                "The message ID should not come from the top-level Id property");
        }
    }

    public class Context : ScenarioContext
    {
        public bool Handled { get; set; }
        public string Type { get; set; }
        public string Name { get; set; }
        public string MessageId { get; set; }
        public string EnclosedMessageTypes { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer>(c =>
                c.GetCloudEventsConfiguration()
                    .EnvelopeUnwrappers
                    .Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
                    .EnvelopeHandlingMode = JsonStructureEnvelopeHandlingMode.Permissive);

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<SampleMessage>
        {
            public Task Handle(SampleMessage message, IMessageHandlerContext context)
            {
                testContext.Handled = true;
                testContext.Type = message.Type;
                testContext.MessageId = context.MessageId;
                testContext.EnclosedMessageTypes = context.MessageHeaders[Headers.EnclosedMessageTypes];
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    public class SampleMessage : IMessage
    {
        public string Type { get; set; }
        public string Id { get; set; }
    }
}
