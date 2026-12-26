namespace NServiceBus.AcceptanceTests.Sending;

using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;

// Q3: sends from a handler and a send started by a routing-stage behavior each get their own decision, and the outer send keeps its own.
public class When_sending_nested_messages : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_decide_each_send_separately()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.When(session => session.SendLocal(new Trigger())))
            .WithEndpoint<Receiver>()
            .Done(c => c.Dispatched.Count(o => o.Destination == Conventions.EndpointNamingConvention(typeof(Receiver))) >= 4)
            .Run();

        var toReceiver = context.Dispatched
            .Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(Receiver)))
            .ToDictionary(o => o.MessageId);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(toReceiver["outer"].IsWrapped, Is.True, "The option wraps the outer send");
            Assert.That(toReceiver["nested-in-routing"].IsWrapped, Is.False, "The message type rule applies to the send started in the outer routing stage");
            Assert.That(toReceiver["sibling-rule"].IsWrapped, Is.False, "The message type rule applies to a later send from the handler");
            Assert.That(toReceiver["sibling-default"].IsWrapped, Is.True, "The endpoint default applies to a later send from the handler");
        }
    }

    public class Context : SendingSpikeContext;

    static readonly AsyncLocal<IMessageHandlerContext> CurrentHandlerContext = new();

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() =>
            EndpointSetup<DefaultServer>((c, r) =>
            {
                var sending = c.EnableCloudEventsSending();
                sending.WrapByDefault = true;
                sending.WrapMessageType(typeof(NotWrappedByRule), wrap: false);
                c.RecordDispatchedOperations((Context)r.ScenarioContext, Conventions.EndpointNamingConvention(typeof(Sender)));
                c.ConfigureRouting().RouteToEndpoint(typeof(NotWrappedByRule), typeof(Receiver));
                c.ConfigureRouting().RouteToEndpoint(typeof(WrappedByDefault), typeof(Receiver));
                // Registered without ordering, so it runs before the wrapper; see When_a_routing_stage_behavior_runs_after_the_wrapper.
                c.Pipeline.Register(new SendFromRoutingStage(), "Sends a message while the outer message is in the routing stage");
            });

        class SendFromRoutingStage : Behavior<IRoutingContext>
        {
            public override async Task Invoke(IRoutingContext context, Func<Task> next)
            {
                if (context.Message.MessageId == "outer" && CurrentHandlerContext.Value is { } handlerContext)
                {
                    var options = new SendOptions();
                    options.SetMessageId("nested-in-routing");
                    await handlerContext.Send(new NotWrappedByRule(), options);
                }

                await next();
            }
        }

        [Handler]
        public class Handler : IHandleMessages<Trigger>
        {
            public async Task Handle(Trigger message, IMessageHandlerContext context)
            {
                CurrentHandlerContext.Value = context;

                var outer = new SendOptions();
                outer.SetMessageId("outer");
                outer.WrapAsCloudEvent();
                await context.Send(new NotWrappedByRule(), outer);

                var siblingRule = new SendOptions();
                siblingRule.SetMessageId("sibling-rule");
                await context.Send(new NotWrappedByRule(), siblingRule);

                var siblingDefault = new SendOptions();
                siblingDefault.SetMessageId("sibling-default");
                await context.Send(new WrappedByDefault(), siblingDefault);
            }
        }
    }

    public class Receiver : EndpointConfigurationBuilder
    {
        public Receiver() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler : IHandleMessages<NotWrappedByRule>, IHandleMessages<WrappedByDefault>
        {
            public Task Handle(NotWrappedByRule message, IMessageHandlerContext context) => Task.CompletedTask;

            public Task Handle(WrappedByDefault message, IMessageHandlerContext context) => Task.CompletedTask;
        }
    }

    public class Trigger : ICommand;

    public class NotWrappedByRule : ICommand;

    public class WrappedByDefault : ICommand;
}