namespace NServiceBus.AcceptanceTests.Sending;

using System.Collections.Concurrent;
using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NUnit.Framework;

// Q7: the responder has no rules and no default. A reply to a CloudEvent is wrapped because of the marker header; a reply to a regular message is not.
public class When_replying_to_incoming_message : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_reply_in_the_incoming_format_unless_the_reply_option_overrides_it()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Requester>(b => b.When(async session =>
            {
                var wrapped = new SendOptions();
                wrapped.WrapAsCloudEvent();
                await session.Send(new Ask { Kind = "wrapped" }, wrapped);

                await session.Send(new Ask { Kind = "regular" });

                var overridden = new SendOptions();
                overridden.WrapAsCloudEvent();
                await session.Send(new Ask { Kind = "overridden" }, overridden);
            }))
            .WithEndpoint<Responder>()
            .Done(c => c.Answers.Count == 3)
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Answers["wrapped"], Is.EqualTo(CloudEventsIncomingFormat.JsonStructured), "A reply to a CloudEvent is a CloudEvent");
            Assert.That(context.Answers["regular"], Is.EqualTo("none"), "A reply to a regular message stays regular");
            Assert.That(context.Answers["overridden"], Is.EqualTo("none"), "The reply option overrides the incoming format");
        }
    }

    public class Context : ScenarioContext
    {
        public ConcurrentDictionary<string, string> Answers { get; } = new();
    }

    public class Requester : EndpointConfigurationBuilder
    {
        public Requester() =>
            EndpointSetup<DefaultServer>(c =>
            {
                _ = c.EnableCloudEventsSending();
                c.ConfigureRouting().RouteToEndpoint(typeof(Ask), typeof(Responder));
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Answer>
        {
            public Task Handle(Answer message, IMessageHandlerContext context)
            {
                testContext.Answers[message.Kind] = context.MessageHeaders.GetValueOrDefault(CloudEventsIncomingFormat.HeaderName, "none");
                return Task.CompletedTask;
            }
        }
    }

    public class Responder : EndpointConfigurationBuilder
    {
        public Responder() => EndpointSetup<DefaultServer>(c => c.EnableCloudEventsSending());

        [Handler]
        public class Handler : IHandleMessages<Ask>
        {
            public Task Handle(Ask message, IMessageHandlerContext context)
            {
                var options = new ReplyOptions();
                if (message.Kind == "overridden")
                {
                    options.DoNotWrapAsCloudEvent();
                }

                return context.Reply(new Answer { Kind = message.Kind }, options);
            }
        }
    }

    public class Ask : ICommand
    {
        public string Kind { get; set; }
    }

    public class Answer : IMessage
    {
        public string Kind { get; set; }
    }
}