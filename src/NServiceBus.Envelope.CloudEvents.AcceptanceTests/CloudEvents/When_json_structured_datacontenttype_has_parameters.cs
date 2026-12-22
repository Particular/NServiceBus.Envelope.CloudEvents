namespace NServiceBus.AcceptanceTests.CloudEvents;

using System.Text;
using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;

public class When_json_structured_datacontenttype_has_parameters : NServiceBusAcceptanceTest
{
    [Test]
    public async Task The_data_is_deserialized_as_json()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(g => g.When(b => b.SendLocal(new Message())))
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo("1234-1234-1234"));
            Assert.That(context.AppInfoA, Is.EqualTo("abc"));
        }
    }

    class RawCloudEventBehavior : IBehavior<IDispatchContext, IDispatchContext>
    {
        // The structured example from the Google Cloud Pub/Sub protocol binding for CloudEvents
        const string Body = """
            {"specversion":"1.0","type":"com.example.someevent","time":"2018-04-05T03:56:24Z","id":"1234-1234-1234","source":"/mycontext/subcontext","datacontenttype":"application/json; charset=utf-8","data":{"AppInfoA":"abc"}}
            """;

        public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
        {
            var outgoingMessage = context.Operations.First().Message;
            outgoingMessage.Headers.Clear();
            outgoingMessage.Headers[Headers.ContentType] = "application/cloudevents+json; charset=utf-8";
            outgoingMessage.UpdateBody(Encoding.UTF8.GetBytes(Body));

            return next(context);
        }
    }

    public class Context : ScenarioContext
    {
        public string MessageId { get; set; }
        public string AppInfoA { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                c.GetCloudEventsConfiguration().TypeMappings.Add("com.example.someevent", [typeof(Message)]);
                c.Pipeline.Register("RawCloudEventBehavior", new RawCloudEventBehavior(), "Writes a raw CloudEvent");
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.MessageId = context.MessageId;
                testContext.AppInfoA = message.AppInfoA;
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    public class Message : IMessage
    {
        public string AppInfoA { get; set; }
    }
}