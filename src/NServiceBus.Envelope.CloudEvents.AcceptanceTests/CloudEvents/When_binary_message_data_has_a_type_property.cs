namespace NServiceBus.AcceptanceTests.CloudEvents;

using AcceptanceTesting;
using EndpointTemplates;
using Envelope.CloudEvents;
using NServiceBus.Pipeline;
using NUnit.Framework;

public class When_binary_message_data_has_a_type_property : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Strict_mode_leaves_it_to_the_binary_handler()
    {
        var context = await Run(JsonStructureEnvelopeHandlingMode.Strict);

        Assert.That(context.UnwrappedHeaders[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(Message).AssemblyQualifiedName));
    }

    // Fails today: with the default unwrapper order, the permissive JSON structured handler runs first and unwraps the data
    // of this binary-mode CloudEvent as if it were the envelope. Permissive mode is not part of the specification, so this
    // asks whether the default order should change, not whether the handler follows the specification.
    [Test]
    public async Task Permissive_mode_leaves_it_to_the_binary_handler()
    {
        var context = await Run(JsonStructureEnvelopeHandlingMode.Permissive);

        Assert.That(context.UnwrappedHeaders[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(Message).AssemblyQualifiedName));
    }

    static Task<Context> Run(JsonStructureEnvelopeHandlingMode mode) =>
        Scenario.Define<Context>(c => c.Mode = mode)
            .WithEndpoint<Endpoint>(b => b.When(session => session.SendLocal(new Message { Type = "Express", Name = "order-1" })))
            .Done(c => c.UnwrappedHeaders != null)
            .Run();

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

    class CaptureAndStop(Context testContext) : IBehavior<IIncomingPhysicalMessageContext, IIncomingPhysicalMessageContext>
    {
        public Task Invoke(IIncomingPhysicalMessageContext context, Func<IIncomingPhysicalMessageContext, Task> next)
        {
            testContext.UnwrappedHeaders = new Dictionary<string, string>(context.Message.Headers);
            return Task.CompletedTask;
        }
    }

    public class Context : ScenarioContext
    {
        public JsonStructureEnvelopeHandlingMode Mode { get; set; }
        public Dictionary<string, string> UnwrappedHeaders { get; set; }
    }

    public class Endpoint : EndpointConfigurationBuilder
    {
        public Endpoint() =>
            EndpointSetup<DefaultServer, Context>((c, testContext) =>
            {
                var config = c.GetCloudEventsConfiguration();
                config.TypeMappings.Add("com.example.someevent", [typeof(Message)]);
                config.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!.EnvelopeHandlingMode = testContext.Mode;

                c.Pipeline.Register(new BinaryModeBehavior(), "Sends the message as a binary-mode CloudEvent");
                c.Pipeline.Register(new CaptureAndStop(testContext), "Captures the unwrapped message");
            });
    }

    public class Message : IMessage
    {
        public string Type { get; set; }
        public string Name { get; set; }
    }
}