namespace NServiceBus.AcceptanceTests.Sending;

using System.Diagnostics;
using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NServiceBus.Pipeline;
using NUnit.Framework;

// Q6: an NServiceBus receiver with the envelope handler reads the wrapped message, and the message ID, type, reply address, and trace continue.
public class When_wrapped_message_round_trips : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_continue_identity_type_reply_address_and_trace()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "NServiceBus.Core",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        var context = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.When(session =>
            {
                var options = new SendOptions();
                options.SetMessageId("round-trip-id");
                options.SetHeader("x-custom", "kept");
                return session.Send(new Ping { Value = "hello" }, options);
            }))
            .WithEndpoint<Receiver>()
            .Done(c => c.Received)
            .Run();

        var wrapped = context.Dispatched.Single(o => o.MessageId == "round-trip-id");
        TestContext.Out.WriteLine("Transport headers of the wrapped message: " + string.Join(", ", wrapped.Headers.Keys.Order()));
        TestContext.Out.WriteLine("Body: " + System.Text.Encoding.UTF8.GetString(wrapped.Body));

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.MessageId, Is.EqualTo("round-trip-id"));
            Assert.That(context.Value, Is.EqualTo("hello"), "The payload deserialized as the sent type");
            Assert.That(context.ReplyToAddress, Is.EqualTo(Conventions.EndpointNamingConvention(typeof(Sender))), "source carries the reply address");
            Assert.That(context.CustomHeader, Is.EqualTo("kept"), "User headers travel as transport headers");
            Assert.That(context.SenderTraceId, Is.Not.Null);
            Assert.That(context.ReceiverTraceId, Is.EqualTo(context.SenderTraceId), "The receiver continues the sender's trace");
            Assert.That(context.TraceParentAttribute, Is.EqualTo(context.SenderActivityId));
            Assert.That(wrapped.Headers.Keys.Where(k => k.StartsWith("NServiceBus.")), Is.EquivalentTo(new[] { Headers.ContentType }));
            Assert.That(wrapped.Headers, Does.ContainKey("traceparent"), "Core writes trace context after the routing stage");
            // Core promotes NServiceBus headers to span tags in RoutingToDispatchConnector, after the wrapper removed them.
            Assert.That(context.SenderActivity.GetTagItem("nservicebus.enclosed_message_types"), Is.Null);
            Assert.That(context.SenderActivity.GetTagItem("nservicebus.content_type"), Is.EqualTo("application/cloudevents+json"));
        }
    }

    public class Context : SendingSpikeContext
    {
        public bool Received { get; set; }
        public string MessageId { get; set; }
        public string Value { get; set; }
        public string ReplyToAddress { get; set; }
        public string CustomHeader { get; set; }
        public string SenderTraceId { get; set; }
        public string SenderActivityId { get; set; }
        public Activity SenderActivity { get; set; }
        public string ReceiverTraceId { get; set; }
        public string TraceParentAttribute { get; set; }
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() =>
            EndpointSetup<DefaultServer>((c, r) =>
            {
                var testContext = (Context)r.ScenarioContext;
                c.EnableCloudEventsSending().WrapDestination(Conventions.EndpointNamingConvention(typeof(Receiver)));
                c.ConfigureRouting().RouteToEndpoint(typeof(Ping), typeof(Receiver));
                c.RecordDispatchedOperations(testContext, Conventions.EndpointNamingConvention(typeof(Sender)));
                c.Pipeline.Register(new AfterWrapperStep("RecordSenderTrace", typeof(RecordSenderTrace), _ => new RecordSenderTrace(testContext)));
            });

        class RecordSenderTrace(Context testContext) : Behavior<IRoutingContext>
        {
            public override Task Invoke(IRoutingContext context, Func<Task> next)
            {
                if (context.Message.MessageId == "round-trip-id")
                {
                    testContext.SenderTraceId = Activity.Current?.TraceId.ToString();
                    testContext.SenderActivityId = Activity.Current?.Id;
                    testContext.SenderActivity = Activity.Current;
                }

                return next();
            }
        }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Ping>
        {
            public Task Handle(Ping message, IMessageHandlerContext context)
            {
                testContext.MessageId = context.MessageId;
                testContext.Value = message.Value;
                testContext.ReplyToAddress = context.ReplyToAddress;
                testContext.CustomHeader = context.MessageHeaders.GetValueOrDefault("x-custom");
                testContext.ReceiverTraceId = Activity.Current?.TraceId.ToString();
                testContext.TraceParentAttribute = context.MessageHeaders.GetValueOrDefault("traceparent");
                Assert.That(context.MessageHeaders[CloudEventsIncomingFormat.HeaderName], Is.EqualTo(CloudEventsIncomingFormat.JsonStructured));
                testContext.Received = true;
                return Task.CompletedTask;
            }
        }
    }

    public class Ping : ICommand
    {
        public string Value { get; set; }
    }
}