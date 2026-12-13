namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting;
using EndpointTemplates;
using NUnit.Framework;

public class When_receiving_http_binary_with_xml_data : NServiceBusAcceptanceTest
{
    const string Body = """<?xml version="1.0"?><Message xmlns="http://tempuri.net/NServiceBus.AcceptanceTests"><AppInfoA>abc</AppInfoA></Message>""";

    static Dictionary<string, string> CloudEventAttributes(string contentTypeAttribute, string contentType) => new()
    {
        { "ce-specversion", "1.0" },
        { "ce-type", "com.example.someevent" },
        { "ce-source", "/mycontext" },
        { "ce-id", "X234-1234-1234" },
        { contentTypeAttribute, contentType }
    };

    [Test, CancelAfter(120_000)]
    public async Task Should_use_the_deserializer_named_by_the_NServiceBus_ContentType_attribute(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(_ => NativeSqsMessage.Send<Receiver>(CloudEventAttributes(Headers.ContentType, ContentTypes.Xml), Body)))
            .Done(c => c.Received)
            .Run(cancellationToken);

        Assert.That(context.AppInfoA, Is.EqualTo("abc"));
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string AppInfoA { get; set; }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c =>
        {
            c.UseSerialization<SystemJsonSerializer>();
            c.AddDeserializer<XmlSerializer>();
            c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.someevent", [typeof(Message)]);
        });

        public class MyMessageHandler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.AppInfoA = message.AppInfoA;
                testContext.Received = true;
                return Task.CompletedTask;
            }
        }
    }

    public class Message : ICommand
    {
        public string AppInfoA { get; set; }
    }
}