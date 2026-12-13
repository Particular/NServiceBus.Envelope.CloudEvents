namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using AcceptanceTesting.Customization;
using Azure.Messaging.ServiceBus;
using EndpointTemplates;
using NUnit.Framework;

public class When_receiving_native_json_structured : NServiceBusAcceptanceTest
{
    const string CloudEventId = "A234-1234-1234";

    const string Body = """
                        {
                          "specversion" : "1.0",
                          "type" : "com.example.someevent",
                          "source" : "/mycontext",
                          "id" : "A234-1234-1234",
                          "time" : "2018-04-05T17:31:00Z",
                          "datacontenttype" : "application/json",
                          "data" : {
                            "appinfoA" : "abc",
                            "appinfoB" : 123,
                            "appinfoC" : true
                          }
                        }
                        """;

    [Test, CancelAfter(120_000)]
    public async Task Should_unwrap_in_strict_mode_from_the_native_content_type(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Receiver>(c => c.When(async _ =>
            {
                // A producer outside NServiceBus sets only the native ContentType, which the transport maps to NServiceBus.ContentType.
                var queuePath = $"{ConfigureEndpointAzureServiceBusTransport.FixtureToken()}/{Conventions.EndpointNamingConvention(typeof(Receiver))}";
                await using var client = new ServiceBusClient(Environment.GetEnvironmentVariable("AzureServiceBus_ConnectionString"));
                await using var sender = client.CreateSender(queuePath);
                await sender.SendMessageAsync(new ServiceBusMessage(Body) { ContentType = "application/cloudevents+json; charset=utf-8" });
            }))
            .Done(c => c.Received)
            .Run(cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo(CloudEventId));
            Assert.That(context.ReceivedMessage.AppInfoA, Is.EqualTo("abc"));
            Assert.That(context.ReceivedMessage.AppInfoB, Is.EqualTo(123));
            Assert.That(context.ReceivedMessage.AppInfoC, Is.True);
        }
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string MessageId { get; set; }
        public Message ReceivedMessage { get; set; }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c =>
        {
            c.UseSerialization<SystemJsonSerializer>().Options(new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

            var config = c.GetCloudEventsConfiguration();
            config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
        });

        public class MyMessageHandler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.MessageId = context.MessageId;
                testContext.ReceivedMessage = message;
                testContext.Received = true;
                return Task.CompletedTask;
            }
        }
    }

    public class Message : ICommand
    {
        public string AppInfoA { get; set; }
        public int AppInfoB { get; set; }
        public bool AppInfoC { get; set; }
    }
}