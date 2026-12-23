namespace NServiceBus.AcceptanceTests.CloudEvents;

using System.Text;
using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NServiceBus.Pipeline;
using NUnit.Framework;
using Transport;

// The Deprecation extension carries a boolean attribute, which the JSON event format maps to JSON true.
// https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/deprecation.md
public class When_json_structured_boolean_extension_attribute_received : NServiceBusAcceptanceTest
{
    const string CloudEventId = "1234-1234-1234";

    [Test]
    public async Task The_event_is_handled_in_strict_mode()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<StrictEndpoint>(g => g.When(b => b.SendLocal(new Message())))
            .Run();

        AssertEventUnwrapped(context);
    }

    [Test]
    public async Task The_event_is_handled_in_permissive_mode()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<PermissiveEndpoint>(g => g.When(b => b.SendLocal(new Message())))
            .Run();

        AssertEventUnwrapped(context);
    }

    static void AssertEventUnwrapped(Context context)
    {
        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Headers[Headers.MessageId], Is.EqualTo(CloudEventId), "Should populate the NServiceBus.MessageId header with the CloudEvent id");
            Assert.That(context.Headers["deprecated"], Is.EqualTo("true"), "Should copy the boolean extension attribute to a header");
            Assert.That(context.AppInfoA, Is.EqualTo("abc"));
        }
    }

    class RawCloudEventBehavior : IBehavior<IDispatchContext, IDispatchContext>
    {
        const string Body = """
            {"specversion":"1.0","type":"com.example.someevent","time":"2018-04-05T03:56:24Z","id":"1234-1234-1234","source":"/mycontext/subcontext","datacontenttype":"application/json","deprecated":true,"data":{"AppInfoA":"abc"}}
            """;

        public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
        {
            OutgoingMessage outgoingMessage = context.Operations.First().Message;

            Dictionary<string, string> headers = outgoingMessage.Headers;
            headers.Clear();
            headers[Headers.ContentType] = "application/cloudevents+json; charset=utf-8";
            outgoingMessage.UpdateBody(Encoding.UTF8.GetBytes(Body));

            return next(context);
        }
    }

    public class StrictEndpoint : EndpointConfigurationBuilder
    {
        public StrictEndpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.someevent", [typeof(Message)]);

                c.Pipeline.Register("RawCloudEventBehavior", new RawCloudEventBehavior(),
                    "Writes a raw CloudEvent");
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.Headers = context.MessageHeaders.ToDictionary(x => x.Key, x => x.Value);
                testContext.AppInfoA = message.AppInfoA;
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    public class PermissiveEndpoint : EndpointConfigurationBuilder
    {
        public PermissiveEndpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                var config = c.GetCloudEventsConfiguration();
                config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
                config.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
                    .EnvelopeHandlingMode = JsonStructureEnvelopeHandlingMode.Permissive;

                c.Pipeline.Register("RawCloudEventBehavior", new RawCloudEventBehavior(),
                    "Writes a raw CloudEvent");
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.Headers = context.MessageHeaders.ToDictionary(x => x.Key, x => x.Value);
                testContext.AppInfoA = message.AppInfoA;
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    public class Context : ScenarioContext
    {
        public Dictionary<string, string> Headers { get; set; }
        public string AppInfoA { get; set; }
    }

    public class Message : IMessage
    {
        public string AppInfoA { get; set; }
    }
}
