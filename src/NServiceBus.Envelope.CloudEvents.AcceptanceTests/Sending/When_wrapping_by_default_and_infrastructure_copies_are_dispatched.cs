namespace NServiceBus.AcceptanceTests.Sending;

using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NUnit.Framework;

// Q1: the endpoint wraps every send by default. Delayed retries, the error queue copy, the audit copy, and a forward must stay unwrapped.
public class When_wrapping_by_default_and_infrastructure_copies_are_dispatched : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_wrap_only_the_handler_sends()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.DoNotFailOnErrorMessages().When(async session =>
            {
                var failing = new SendOptions();
                failing.RouteToThisEndpoint();
                failing.DoNotWrapAsCloudEvent();
                failing.SetMessageId("failing-trigger");
                await session.Send(new FailingTrigger(), failing);

                var succeeding = new SendOptions();
                succeeding.RouteToThisEndpoint();
                succeeding.DoNotWrapAsCloudEvent();
                succeeding.SetMessageId("succeeding-trigger");
                await session.Send(new SucceedingTrigger(), succeeding);
            }))
            .WithEndpoint<Downstream>()
            .WithEndpoint<AuditSpy>()
            .WithEndpoint<ErrorSpy>()
            .WithEndpoint<ForwardSpy>()
            .Done(c => c.AuditReceived && c.ErrorReceived && c.ForwardReceived && c.DownstreamReceived >= 5)
            .Run();

        var sender = Conventions.EndpointNamingConvention(typeof(Sender));
        var fromSender = context.Dispatched.Where(o => o.Endpoint == sender).ToList();
        var handlerSends = fromSender.Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(Downstream))).ToList();
        var delayedRetries = fromSender.Where(o => o.Destination == sender && o.MessageId == "failing-trigger" && o.Properties.DelayDeliveryWith != null).ToList();
        var errorCopies = fromSender.Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(ErrorSpy))).ToList();
        var auditCopies = fromSender.Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(AuditSpy))).ToList();
        var forwards = fromSender.Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(ForwardSpy))).ToList();

        using (Assert.EnterMultipleScope())
        {
            // Two immediate attempts before and two after the delayed retry of the failing trigger, plus the succeeding trigger.
            Assert.That(handlerSends, Has.Count.EqualTo(5));
            Assert.That(handlerSends.All(o => o.IsWrapped), Is.True, "Every handler send is wrapped by the endpoint default");
            Assert.That(delayedRetries, Has.Count.EqualTo(1));
            Assert.That(errorCopies, Has.Count.EqualTo(1));
            Assert.That(auditCopies, Has.Count.GreaterThanOrEqualTo(1));
            Assert.That(forwards, Has.Count.EqualTo(1));
            Assert.That(delayedRetries.Concat(errorCopies).Concat(auditCopies).Concat(forwards).Any(o => o.IsWrapped), Is.False, "Infrastructure copies stay unwrapped");
            Assert.That(errorCopies[0].Headers, Does.ContainKey(Headers.EnclosedMessageTypes));
        }
    }

    public class Context : SendingSpikeContext
    {
        public bool AuditReceived { get; set; }
        public bool ErrorReceived { get; set; }
        public bool ForwardReceived { get; set; }
        public int DownstreamReceived => downstreamReceived;
        public void OnDownstreamReceived() => Interlocked.Increment(ref downstreamReceived);
        int downstreamReceived;
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() =>
            EndpointSetup<DefaultServer>((c, r) =>
            {
                c.EnableCloudEventsSending().WrapByDefault = true;
                c.RecordDispatchedOperations((Context)r.ScenarioContext, Conventions.EndpointNamingConvention(typeof(Sender)));
                c.AuditProcessedMessagesTo<AuditSpy>();
                c.SendFailedMessagesTo<ErrorSpy>();
                var recoverability = c.Recoverability();
                recoverability.Immediate(i => i.NumberOfRetries(1));
                recoverability.Delayed(d => d.NumberOfRetries(1).TimeIncrease(TimeSpan.FromMilliseconds(100)));
                c.ConfigureRouting().RouteToEndpoint(typeof(Wrapped), typeof(Downstream));
            });

        [Handler]
        public class Handler : IHandleMessages<FailingTrigger>, IHandleMessages<SucceedingTrigger>
        {
            public async Task Handle(FailingTrigger message, IMessageHandlerContext context)
            {
                var options = new SendOptions();
                options.RequireImmediateDispatch();
                await context.Send(new Wrapped(), options);
                throw new SimulatedException("The handler fails after an immediate send");
            }

            public async Task Handle(SucceedingTrigger message, IMessageHandlerContext context)
            {
                await context.Send(new Wrapped());
                await context.ForwardCurrentMessageTo(Conventions.EndpointNamingConvention(typeof(ForwardSpy)));
            }
        }
    }

    public class Downstream : EndpointConfigurationBuilder
    {
        public Downstream() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<Wrapped>
        {
            public Task Handle(Wrapped message, IMessageHandlerContext context)
            {
                Assert.That(context.MessageHeaders[CloudEventsIncomingFormat.HeaderName], Is.EqualTo(CloudEventsIncomingFormat.JsonStructured));
                testContext.OnDownstreamReceived();
                return Task.CompletedTask;
            }
        }
    }

    public class AuditSpy : EndpointConfigurationBuilder
    {
        public AuditSpy() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<SucceedingTrigger>
        {
            public Task Handle(SucceedingTrigger message, IMessageHandlerContext context)
            {
                testContext.AuditReceived = true;
                return Task.CompletedTask;
            }
        }
    }

    public class ErrorSpy : EndpointConfigurationBuilder
    {
        public ErrorSpy() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<FailingTrigger>
        {
            public Task Handle(FailingTrigger message, IMessageHandlerContext context)
            {
                testContext.ErrorReceived = true;
                return Task.CompletedTask;
            }
        }
    }

    public class ForwardSpy : EndpointConfigurationBuilder
    {
        public ForwardSpy() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<SucceedingTrigger>
        {
            public Task Handle(SucceedingTrigger message, IMessageHandlerContext context)
            {
                testContext.ForwardReceived = true;
                return Task.CompletedTask;
            }
        }
    }

    public class FailingTrigger : ICommand;

    public class SucceedingTrigger : ICommand;

    public class Wrapped : ICommand;
}