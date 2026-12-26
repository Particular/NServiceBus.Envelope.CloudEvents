namespace NServiceBus.AcceptanceTests.Sending;

using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using MessageMutator;
using NServiceBus.Envelope.CloudEvents;
using NUnit.Framework;

// Q4: the decision is recorded in the physical stage from NServiceBus.EnclosedMessageTypes, after the logical message mutators ran.
public class When_mutator_replaces_message_type : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_apply_the_rule_of_the_replacement_type()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.When(session => session.Send(new OriginalMessage())))
            .WithEndpoint<Receiver>()
            .Done(c => c.Received)
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.IncomingFormat, Is.EqualTo(CloudEventsIncomingFormat.JsonStructured));
            Assert.That(context.CloudEventType, Is.EqualTo("com.example.replacement"));
        }
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string IncomingFormat { get; set; }
        public string CloudEventType { get; set; }
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() =>
            EndpointSetup<DefaultServer>(c =>
            {
                var sending = c.EnableCloudEventsSending();
                sending.WrapMessageType(typeof(OriginalMessage), wrap: false);
                sending.WrapMessageType(typeof(ReplacementMessage));
                sending.MapOutgoingType(typeof(ReplacementMessage), "com.example.replacement");
                c.ConfigureRouting().RouteToEndpoint(typeof(OriginalMessage), typeof(Receiver));
                c.RegisterMessageMutator(new ReplaceMessageMutator());
            });

        class ReplaceMessageMutator : IMutateOutgoingMessages
        {
            public Task MutateOutgoing(MutateOutgoingMessageContext context)
            {
                if (context.OutgoingMessage is OriginalMessage)
                {
                    context.OutgoingMessage = new ReplacementMessage();
                }

                return Task.CompletedTask;
            }
        }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c => c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.replacement", [typeof(ReplacementMessage)]));

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<ReplacementMessage>
        {
            public Task Handle(ReplacementMessage message, IMessageHandlerContext context)
            {
                testContext.IncomingFormat = context.MessageHeaders.GetValueOrDefault(CloudEventsIncomingFormat.HeaderName);
                testContext.CloudEventType = context.MessageHeaders.GetValueOrDefault("type");
                testContext.Received = true;
                return Task.CompletedTask;
            }
        }
    }

    public class OriginalMessage : IMessage;

    public class ReplacementMessage : IMessage;
}