namespace NServiceBus.AcceptanceTests.Sending;

using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Pipeline;
using NUnit.Framework;

// Q2: the outbox stores the operation after the routing stage, so a replay dispatches the stored envelope without wrapping again.
public class When_outbox_replays_wrapped_operation : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_dispatch_the_bytes_written_on_the_first_attempt()
    {
        var context = await Scenario.Define<Context>()
            .WithEndpoint<OutboxEndpoint>(b => b.When(session => session.SendLocal(new PlaceOrder())))
            .WithEndpoint<Downstream>()
            .Done(c => c.DownstreamReceived)
            .Run();

        var replayed = context.Dispatched.Where(o => o.Destination == Conventions.EndpointNamingConvention(typeof(Downstream))).ToList();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(context.HandlerInvocations, Is.EqualTo(1), "The retry replays the stored operations without running the handler");
            Assert.That(context.BatchDispatchAttempts, Is.EqualTo(2));
            Assert.That(context.WrappedBodies, Has.Count.EqualTo(1), "The routing stage wraps once");
            Assert.That(replayed, Has.Count.EqualTo(1));
            Assert.That(replayed[0].IsWrapped, Is.True);
            Assert.That(replayed[0].Body, Is.EqualTo(context.WrappedBodies.Single()), "The replay dispatches the bytes of the first attempt");
        }
    }

    public class Context : SendingSpikeContext
    {
        public int HandlerInvocations => handlerInvocations;
        public int BatchDispatchAttempts => batchDispatchAttempts;
        public List<byte[]> WrappedBodies { get; } = [];
        public bool DownstreamReceived { get; set; }

        public int IncrementHandlerInvocations() => Interlocked.Increment(ref handlerInvocations);
        public int IncrementBatchDispatchAttempts() => Interlocked.Increment(ref batchDispatchAttempts);

        int handlerInvocations;
        int batchDispatchAttempts;
    }

    public class OutboxEndpoint : EndpointConfigurationBuilder
    {
        public OutboxEndpoint() =>
            EndpointSetup<DefaultServer>((c, r) =>
            {
                var testContext = (Context)r.ScenarioContext;
                c.LimitMessageProcessingConcurrencyTo(1);
                c.ConfigureTransport().TransportTransactionMode = TransportTransactionMode.ReceiveOnly;
                c.EnableOutbox();
                c.Recoverability().Immediate(i => i.NumberOfRetries(1));
                c.EnableCloudEventsSending().WrapMessageType(typeof(OrderPlaced));
                c.ConfigureRouting().RouteToEndpoint(typeof(OrderPlaced), typeof(Downstream));
                c.RecordDispatchedOperations(testContext, Conventions.EndpointNamingConvention(typeof(OutboxEndpoint)));
                c.Pipeline.Register(new FailFirstBatchDispatch(testContext), "Fails the first batch dispatch after the outbox stored the operations");
                c.Pipeline.Register(new AfterWrapperStep("RecordWrappedBody", typeof(RecordWrappedBody), _ => new RecordWrappedBody(testContext)));
            });

        class FailFirstBatchDispatch(Context testContext) : IBehavior<IBatchDispatchContext, IBatchDispatchContext>
        {
            public Task Invoke(IBatchDispatchContext context, Func<IBatchDispatchContext, Task> next) =>
                testContext.IncrementBatchDispatchAttempts() == 1
                    ? throw new SimulatedException("Dispatch fails after the outbox stored the operations")
                    : next(context);
        }

        class RecordWrappedBody(Context testContext) : Behavior<IRoutingContext>
        {
            public override Task Invoke(IRoutingContext context, Func<Task> next)
            {
                if (context.Message.Headers.TryGetValue(Headers.ContentType, out var contentType) && contentType == "application/cloudevents+json")
                {
                    lock (testContext.WrappedBodies)
                    {
                        testContext.WrappedBodies.Add(context.Message.Body.ToArray());
                    }
                }

                return next();
            }
        }

        [Handler]
        public class PlaceOrderHandler(Context testContext) : IHandleMessages<PlaceOrder>
        {
            public Task Handle(PlaceOrder message, IMessageHandlerContext context)
            {
                _ = testContext.IncrementHandlerInvocations();
                return context.Send(new OrderPlaced());
            }
        }
    }

    public class Downstream : EndpointConfigurationBuilder
    {
        public Downstream() => EndpointSetup<DefaultServer>();

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<OrderPlaced>
        {
            public Task Handle(OrderPlaced message, IMessageHandlerContext context)
            {
                testContext.DownstreamReceived = true;
                return Task.CompletedTask;
            }
        }
    }

    public class PlaceOrder : ICommand;

    public class OrderPlaced : ICommand;
}