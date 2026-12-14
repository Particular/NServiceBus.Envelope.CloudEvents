namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using Envelope.CloudEvents;
using NServiceBus.Pipeline;
using NUnit.Framework;

public class When_permissive_mode_runs_after_binary_unwrappers : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Binary_message_whose_data_has_a_type_property_is_unwrapped_by_the_binary_handler()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Endpoint>(b => b.When(session => session.SendLocal(new Message { Type = "Express", Name = "order-1" })))
            .Done(c => c.Handled)
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo("B234-1234-1234"));
            Assert.That(context.EnclosedMessageTypes, Is.EqualTo(typeof(Message).AssemblyQualifiedName));
            Assert.That(context.Type, Is.EqualTo("Express"));
            Assert.That(context.Name, Is.EqualTo("order-1"));
        }
    }

    class BinaryModeBehavior : IBehavior<IDispatchContext, IDispatchContext>
    {
        public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
        {
            var headers = context.Operations.First().Message.Headers;
            headers.Clear();
            headers[Headers.ContentType] = "application/json";
            headers["ce-specversion"] = "1.0";
            headers["ce-type"] = "com.example.someevent";
            headers["ce-source"] = "/mycontext";
            headers["ce-id"] = "B234-1234-1234";

            return next(context);
        }
    }

    public class Context : ScenarioContext
    {
        public bool Handled { get; set; }
        public string MessageId { get; set; }
        public string EnclosedMessageTypes { get; set; }
        public string Type { get; set; }
        public string Name { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer>(c =>
            {
                var config = c.GetCloudEventsConfiguration();
                config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);

                var structured = config.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!;
                structured.EnvelopeHandlingMode = JsonStructureEnvelopeHandlingMode.Permissive;
                config.EnvelopeUnwrappers.Remove(structured);
                config.EnvelopeUnwrappers.Add(structured);

                c.Pipeline.Register(new BinaryModeBehavior(), "Sends the message as a binary-mode CloudEvent");
            });

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Message>
        {
            public Task Handle(Message message, IMessageHandlerContext context)
            {
                testContext.MessageId = context.MessageId;
                testContext.EnclosedMessageTypes = context.MessageHeaders[Headers.EnclosedMessageTypes];
                testContext.Type = message.Type;
                testContext.Name = message.Name;
                testContext.Handled = true;
                return Task.CompletedTask;
            }
        }
    }

    public class Message : IMessage
    {
        public string Type { get; set; }
        public string Name { get; set; }
    }
}