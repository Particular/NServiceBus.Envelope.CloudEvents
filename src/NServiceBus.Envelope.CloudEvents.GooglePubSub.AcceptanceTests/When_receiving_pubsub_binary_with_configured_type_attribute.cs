namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using EndpointTemplates;
using Envelope.CloudEvents;
using NUnit.Framework;

public class When_receiving_pubsub_binary_with_configured_type_attribute : NServiceBusAcceptanceTest
{
    const string body = """
                        {
                          "appinfoA" : "abc"
                        }
                        """;

    static readonly string messageType = typeof(Message).AssemblyQualifiedName;

    static readonly Dictionary<string, string> attributes = new()
    {
        { "ce-specversion", "1.0" },
        // Mapped to MappedByTypeAttributeMessage, so a result of Message proves the configured attribute won.
        { "ce-type", "com.example.someevent" },
        { "ce-source", "/mycontext" },
        { "ce-id", "C234-1234-1234" },
        { "ce-fullyqualifiedtype", messageType },
        { "content-type", "application/json" },
    };

    [Test, CancelAfter(120_000)]
    public async Task Should_take_the_message_type_from_the_attribute(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                await PubSubMessageSender.PublishToQueueAsync<Receiver>(attributes, body).ConfigureAwait(false);
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.Received, Is.True);
        Assert.That(context.ReceivedMessage.AppInfoA, Is.EqualTo("abc"));
        Assert.That(context.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(messageType));
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public Message ReceivedMessage { get; set; }
        public Dictionary<string, string> Headers { get; set; }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c =>
        {
            var jsonSerializerOptions = new JsonSerializerOptions
            {
                PropertyNameCaseInsensitive = true
            };
            c.UseSerialization<SystemJsonSerializer>().Options(jsonSerializerOptions);

            var config = c.GetCloudEventsConfiguration();
            config.EnvelopeUnwrappers.Add(new CloudEventPubSubBinaryEnvelopeUnwrapper());
            config.MessageTypeAttributes.Add("ce-fullyqualifiedtype");
            config.TypeMappings.Add("com.example.someevent", [typeof(MappedByTypeAttributeMessage)]);
        });

        public class MyMessageHandler : IHandleMessages<Message>
        {
            public MyMessageHandler(Context testContext) => this.testContext = testContext;

            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.Received = true;
                testContext.ReceivedMessage = message;
                testContext.Headers = context.MessageHeaders.ToDictionary(x => x.Key, x => x.Value);
                return Task.CompletedTask;
            }

            readonly Context testContext;
        }
    }

    public class Message : ICommand
    {
        public string AppInfoA { get; set; }
    }

    public class MappedByTypeAttributeMessage : IMessage
    {
        public string AppInfoA { get; set; }
    }
}
