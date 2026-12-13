namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using EndpointTemplates;
using NUnit.Framework;

// The transport writes all headers into this one attribute when DoNotWrapOutgoingMessages is enabled.
public class When_receiving_http_binary_in_headers_attribute : NServiceBusAcceptanceTest
{
    const string CloudEventId = "H234-1234-1234";

    [Test, CancelAfter(120_000)]
    public async Task Should_unwrap_from_the_headers_in_the_attribute(CancellationToken cancellationToken = default)
    {
        var headers = JsonSerializer.Serialize(new Dictionary<string, string>
        {
            { "ce-specversion", "1.0" },
            { "ce-type", "com.example.someevent" },
            { "ce-source", "/mycontext" },
            { "ce-id", CloudEventId },
            { Headers.ContentType, "application/json" }
        });

        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(_ => NativeSqsMessage.Send<Receiver>(
                new() { { "NServiceBus.AmazonSQS.Headers", headers } },
                """{ "appinfoA" : "abc" }""")))
            .Done(c => c.Received)
            .Run(cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo(CloudEventId));
            Assert.That(context.AppInfoA, Is.EqualTo("abc"));
        }
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string MessageId { get; set; }
        public string AppInfoA { get; set; }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c =>
        {
            c.UseSerialization<SystemJsonSerializer>().Options(new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
            c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.someevent", [typeof(Message)]);
        });

        public class MyMessageHandler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.MessageId = context.MessageId;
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