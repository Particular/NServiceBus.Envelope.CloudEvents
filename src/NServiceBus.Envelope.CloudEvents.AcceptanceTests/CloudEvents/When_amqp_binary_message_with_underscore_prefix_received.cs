namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;
using Transport;

public class When_amqp_binary_message_with_underscore_prefix_received : NServiceBusAcceptanceTest
{
    const string CloudEventId = "9aeb0fdf-c01e-0131-0922-9eb54906e209";

    [Test]
    public async Task An_amqp_binary_cloud_event_with_the_underscore_prefix_is_received()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(g => g.When(b => b.SendLocal(new Message { Api = "PutBlockList" })))
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Headers[Headers.MessageId], Is.EqualTo(CloudEventId), "Should populate the NServiceBus.MessageId header with the CloudEvent id");
            Assert.That(context.Headers[Headers.EnclosedMessageTypes], Does.Contain(typeof(Message).AssemblyQualifiedName));
        }
    }

    class CustomSerializationBehavior : IBehavior<IDispatchContext, IDispatchContext>
    {
        public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
        {
            OutgoingMessage outgoingMessage = context.Operations.First().Message;

            Dictionary<string, string> headers = outgoingMessage.Headers;
            headers.Clear();
            headers[Headers.ContentType] = "application/json; charset=utf-8";
            headers["cloudEvents_specversion"] = "1.0";
            headers["cloudEvents_type"] = "Microsoft.Storage.BlobCreated";
            headers["cloudEvents_source"] = "/subscriptions/{subscription-id}/resourceGroups/{resource-group}/providers/Microsoft.Storage/storageAccounts/{storage-account}";
            headers["cloudEvents_id"] = CloudEventId;
            headers["cloudEvents_time"] = "2019-11-18T15:13:39.4589254Z";

            return next(context);
        }
    }

    public class Context : ScenarioContext
    {
        public Dictionary<string, string> Headers { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                var config = c.GetCloudEventsConfiguration();
                config.TypeMappings.Add("Microsoft.Storage.BlobCreated", [typeof(Message)]);

                c.Pipeline.Register("CustomSerializationBehavior", new CustomSerializationBehavior(),
                    "Serializing message");
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.Headers = context.MessageHeaders.ToDictionary(x => x.Key, x => x.Value);
                testContext.MarkAsCompleted();

                return Task.CompletedTask;
            }
        }
    }

    public class Message : IMessage
    {
        public string Api { get; set; }
    }
}
