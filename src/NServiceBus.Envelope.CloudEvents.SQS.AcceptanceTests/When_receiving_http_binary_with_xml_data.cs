namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Pipeline;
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

    // Locks in incorrect behavior: in binary mode the content type of the message is the datacontenttype, which should select the deserializer.
    // The binary handlers do not set NServiceBus.ContentType from it, so Core would use the main serializer.
    [Test, CancelAfter(120_000)]
    public async Task Should_not_set_NServiceBus_ContentType_from_the_content_type_attribute(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<HeaderCapturingReceiver>(c => c.When(_ => NativeSqsMessage.Send<HeaderCapturingReceiver>(CloudEventAttributes("content-type", "application/xml"), Body)))
            .Done(c => c.UnwrappedHeaders != null)
            .Run(cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.UnwrappedHeaders[Headers.MessageId], Is.EqualTo("X234-1234-1234"));
            Assert.That(context.UnwrappedHeaders["content-type"], Is.EqualTo("application/xml"));
            Assert.That(context.UnwrappedHeaders.ContainsKey(Headers.ContentType), Is.False);
        }
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string AppInfoA { get; set; }
        public Dictionary<string, string> UnwrappedHeaders { get; set; }
    }

    public class HeaderCapturingReceiver : EndpointConfigurationBuilder
    {
        public HeaderCapturingReceiver() => EndpointSetup<DefaultServer, Context>((c, testContext) =>
        {
            c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.someevent", [typeof(Message)]);
            c.Pipeline.Register(new CaptureHeadersAndStop(testContext), "Captures the unwrapped headers before deserialization");
        });

        // Stops before deserialization: a failed unwrapped message has a different message ID in recoverability than in the pipeline, and the acceptance framework does not match the two.
        class CaptureHeadersAndStop(Context testContext) : IBehavior<IIncomingPhysicalMessageContext, IIncomingPhysicalMessageContext>
        {
            public Task Invoke(IIncomingPhysicalMessageContext context, Func<IIncomingPhysicalMessageContext, Task> next)
            {
                testContext.UnwrappedHeaders = new Dictionary<string, string>(context.Message.Headers);
                return Task.CompletedTask;
            }
        }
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