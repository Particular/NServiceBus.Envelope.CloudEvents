namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using EndpointTemplates;
using NUnit.Framework;

// The Pub/Sub binary unwrapper is opt-in. Without it, the HTTP binary handler still recognizes the same ce- attribute
// names that the Pub/Sub binding uses, and decodes their values as the HTTP binding requires.
public class When_pubsub_binary_is_not_opted_in : NServiceBusAcceptanceTest
{
    const string body = """
                        {
                          "appinfoA" : "abc"
                        }
                        """;

    static readonly Dictionary<string, string> attributes = new()
    {
        { "ce-specversion", "1.0" },
        { "ce-type", "com.example.someevent" },
        { "ce-source", "/mycontext" },
        { "ce-id", "C234-1234-1234" },
        { "ce-subject", "my%20file.jpg" },
        { "content-type", "application/json" },
    };

    [Test, CancelAfter(120_000)]
    public async Task Should_decode_ce_attribute_values_as_http_binary(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                await PubSubMessageSender.PublishToQueueAsync<Receiver>(attributes, body).ConfigureAwait(false);
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.Received, Is.True);
        Assert.That(context.Headers["ce-subject"], Is.EqualTo("my file.jpg"));
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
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
            config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
        });

        public class MyMessageHandler : IHandleMessages<Message>
        {
            public MyMessageHandler(Context testContext) => this.testContext = testContext;

            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.Received = true;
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
}
