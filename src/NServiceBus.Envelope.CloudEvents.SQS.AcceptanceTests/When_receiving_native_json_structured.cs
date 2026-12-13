namespace NServiceBus.AcceptanceTests;

using System.Text.Json;
using AcceptanceTesting;
using EndpointTemplates;
using Envelope.CloudEvents;
using NUnit.Framework;

public class When_receiving_native_json_structured : NServiceBusAcceptanceTest
{
    const string CloudEventId = "S234-1234-1234";

    const string Body = """
                        {
                          "specversion" : "1.0",
                          "type" : "com.example.someevent",
                          "source" : "/mycontext",
                          "id" : "S234-1234-1234",
                          "datacontenttype" : "application/json",
                          "data" : {
                            "appinfoA" : "abc"
                          }
                        }
                        """;

    [Test, CancelAfter(120_000)]
    public async Task Strict_mode_unwraps_when_the_NServiceBus_ContentType_attribute_is_set(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<StrictReceiver>(c => c.When(_ => NativeSqsMessage.Send<StrictReceiver>(
                new() { { Headers.ContentType, "application/cloudevents+json; charset=utf-8" } }, Body)))
            .Done(c => c.Received)
            .Run(cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo(CloudEventId));
            Assert.That(context.AppInfoA, Is.EqualTo("abc"));
        }
    }

    [Test, CancelAfter(120_000)]
    public async Task Permissive_mode_unwraps_without_attributes(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<PermissiveReceiver>(c => c.When(_ => NativeSqsMessage.Send<PermissiveReceiver>([], Body)))
            .Done(c => c.Received)
            .Run(cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo(CloudEventId));
            Assert.That(context.AppInfoA, Is.EqualTo("abc"));
        }
    }

    // A limitation rather than a deviation, because CloudEvents defines no SQS binding: SQS has no native content type,
    // and the transport keeps attribute names, so a content-type attribute does not become NServiceBus.ContentType.
    [Test, CancelAfter(120_000)]
    public async Task Strict_mode_does_not_unwrap_when_only_a_content_type_attribute_is_set(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<StrictReceiver>(c => c
                .DoNotFailOnErrorMessages()
                .When(_ => NativeSqsMessage.Send<StrictReceiver>(new() { { "content-type", "application/cloudevents+json; charset=utf-8" } }, Body)))
            .Done(c => !c.FailedMessages.IsEmpty)
            .Run(cancellationToken);

        AssertNotUnwrapped(context);
    }

    [Test, CancelAfter(120_000)]
    public async Task Strict_mode_does_not_unwrap_without_attributes(CancellationToken cancellationToken = default)
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<StrictReceiver>(c => c
                .DoNotFailOnErrorMessages()
                .When(_ => NativeSqsMessage.Send<StrictReceiver>([], Body)))
            .Done(c => !c.FailedMessages.IsEmpty)
            .Run(cancellationToken);

        AssertNotUnwrapped(context);
    }

    static void AssertNotUnwrapped(Context context)
    {
        var failed = context.FailedMessages.Values.SelectMany(f => f).Single();
        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Received, Is.False);
            Assert.That(failed.Exception, Is.TypeOf<MessageDeserializationException>());
        }
    }

    static void ConfigureReceiver(EndpointConfiguration c, JsonStructureEnvelopeHandlingMode mode)
    {
        c.UseSerialization<SystemJsonSerializer>().Options(new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

        var config = c.GetCloudEventsConfiguration();
        config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
        config.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!.EnvelopeHandlingMode = mode;
    }

    public class Context : ScenarioContext
    {
        public bool Received { get; set; }
        public string MessageId { get; set; }
        public string AppInfoA { get; set; }
    }

    public class StrictReceiver : EndpointConfigurationBuilder
    {
        public StrictReceiver() => EndpointSetup<DefaultServer>(c => ConfigureReceiver(c, JsonStructureEnvelopeHandlingMode.Strict));

        public class MyMessageHandler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context) => Record(testContext, message, context);
        }
    }

    public class PermissiveReceiver : EndpointConfigurationBuilder
    {
        public PermissiveReceiver() => EndpointSetup<DefaultServer>(c => ConfigureReceiver(c, JsonStructureEnvelopeHandlingMode.Permissive));

        public class MyMessageHandler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context) => Record(testContext, message, context);
        }
    }

    static Task Record(Context testContext, Message message, IMessageHandlerContext context)
    {
        testContext.MessageId = context.MessageId;
        testContext.AppInfoA = message.AppInfoA;
        testContext.Received = true;
        return Task.CompletedTask;
    }

    public class Message : ICommand
    {
        public string AppInfoA { get; set; }
    }
}