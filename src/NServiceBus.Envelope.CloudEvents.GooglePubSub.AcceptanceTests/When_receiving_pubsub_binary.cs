namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using EndpointTemplates;
using Envelope.CloudEvents;
using NUnit.Framework;

public class When_receiving_pubsub_binary : NServiceBusAcceptanceTest
{
    const string body = """
                        {
                          "appinfoA" : "abc",
                          "appinfoB" : 123,
                          "appinfoC" : true
                        }
                        """;

    static readonly Dictionary<string, string> attributes = new()
    {
        { "ce-specversion", "1.0" },
        { "ce-type", "com.example.someevent" },
        { "ce-source", "/mycontext" },
        { "ce-id", "C234-1234-1234" },
        { "ce-time", "2018-04-05T17:31:00Z" },
        { "ce-subject", "my%20file.jpg" },
        { "ce-comexampleextension1", "value" },
        { "content-type", "application/json" },
    };

    [Test, CancelAfter(120_000)]
    public async Task Should_receive_message(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                await PubSubMessageSender.PublishToQueueAsync<Receiver>(attributes, body).ConfigureAwait(false);
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.Received, Is.True);
        Assert.That(context.ReceivedMessage, Is.Not.Null);
        Assert.That(context.ReceivedMessage.AppInfoA, Is.EqualTo("abc"));
        Assert.That(context.ReceivedMessage.AppInfoB, Is.EqualTo(123));
        Assert.That(context.ReceivedMessage.AppInfoC, Is.EqualTo(true));
    }

    [Test, CancelAfter(120_000)]
    public async Task Should_map_the_attributes_to_NServiceBus_headers(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                await PubSubMessageSender.PublishToQueueAsync<Receiver>(attributes, body).ConfigureAwait(false);
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.Headers[Headers.MessageId], Is.EqualTo("C234-1234-1234"));
        Assert.That(context.Headers[Headers.ReplyToAddress], Is.EqualTo("/mycontext"));
        Assert.That(context.Headers[Headers.EnclosedMessageTypes], Does.Contain(typeof(Message).AssemblyQualifiedName));
        Assert.That(context.Headers[Headers.TimeSent], Is.EqualTo("2018-04-05 17:31:00:000000 Z"));
        Assert.That(context.Headers[Headers.ContentType], Is.EqualTo("application/json"));
    }

    [Test, CancelAfter(120_000)]
    public async Task Should_keep_attribute_values_undecoded(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                await PubSubMessageSender.PublishToQueueAsync<Receiver>(attributes, body).ConfigureAwait(false);
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.Headers["ce-subject"], Is.EqualTo("my%20file.jpg"));
        Assert.That(context.Headers["ce-comexampleextension1"], Is.EqualTo("value"));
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
            config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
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
        public int AppInfoB { get; set; }
        public bool AppInfoC { get; set; }
    }
}
