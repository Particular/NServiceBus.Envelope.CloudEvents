namespace NServiceBus.AcceptanceTests.Sending;

using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;

// Q8: the wrapper cannot run after every routing-stage behavior. A behavior registered after it sees and can change the wrapped message.
public class When_a_routing_stage_behavior_runs_after_the_wrapper : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_leak_headers_added_after_wrapping()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.When(session => session.Send(new Ping())))
            .WithEndpoint<Receiver>()
            .Done(c => c.Received)
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.UnorderedBehaviorSawWrapped, Is.False, "A behavior registered without ordering in endpoint configuration runs before the wrapper");
            Assert.That(context.HeaderAddedAfterWrap, Is.EqualTo("leaked"), "A header added after the wrapper travels next to the envelope");
        }
    }

    [Test]
    public async Task Should_break_the_envelope_when_the_body_changes_after_wrapping()
    {
        var context = await Scenario.Define<Context>(c => c.ReplaceBody = true)
            .WithEndpoint<Sender>(b => b.When(session => session.Send(new Ping())))
            .WithEndpoint<Receiver>(b => b.DoNotFailOnErrorMessages())
            .Done(c => c.Received || !c.FailedMessages.IsEmpty)
            .Run();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.Received, Is.False);
            Assert.That(context.FailedMessages, Is.Not.Empty, "The receiver cannot read a CloudEvent whose body was replaced after wrapping");
        }
    }

    public class Context : ScenarioContext
    {
        public bool ReplaceBody { get; set; }
        public bool UnorderedBehaviorSawWrapped { get; set; }
        public bool Received { get; set; }
        public string HeaderAddedAfterWrap { get; set; }
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() =>
            EndpointSetup<DefaultServer>((c, r) =>
            {
                var testContext = (Context)r.ScenarioContext;
                c.EnableCloudEventsSending().WrapByDefault = true;
                c.ConfigureRouting().RouteToEndpoint(typeof(Ping), typeof(Receiver));
                c.Pipeline.Register(new UnorderedBehavior(testContext), "Registered without ordering");
                c.Pipeline.Register(new AfterWrapperStep("ChangeAfterWrap", typeof(ChangeAfterWrap), _ => new ChangeAfterWrap(testContext)));
            });

        class UnorderedBehavior(Context testContext) : Behavior<IRoutingContext>
        {
            public override Task Invoke(IRoutingContext context, Func<Task> next)
            {
                testContext.UnorderedBehaviorSawWrapped = context.Message.Headers.GetValueOrDefault(Headers.ContentType) == "application/cloudevents+json";
                return next();
            }
        }

        class ChangeAfterWrap(Context testContext) : Behavior<IRoutingContext>
        {
            public override Task Invoke(IRoutingContext context, Func<Task> next)
            {
                context.Message.Headers["NServiceBus.AddedAfterWrap"] = "leaked";
                if (testContext.ReplaceBody)
                {
                    context.Message.UpdateBody(new byte[] { 0x1f, 0x8b, 0x08, 0x00 });
                }

                return next();
            }
        }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>(c => c.Recoverability().Immediate(i => i.NumberOfRetries(0)).Delayed(d => d.NumberOfRetries(0)));

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Ping>
        {
            public Task Handle(Ping message, IMessageHandlerContext context)
            {
                testContext.HeaderAddedAfterWrap = context.MessageHeaders.GetValueOrDefault("NServiceBus.AddedAfterWrap");
                testContext.Received = true;
                return Task.CompletedTask;
            }
        }
    }

    public class Ping : ICommand;
}