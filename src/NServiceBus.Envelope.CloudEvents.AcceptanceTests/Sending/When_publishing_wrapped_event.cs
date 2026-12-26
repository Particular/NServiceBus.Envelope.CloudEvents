namespace NServiceBus.AcceptanceTests.Sending;

using System.Collections.Concurrent;
using AcceptanceTesting;
using AcceptanceTesting.Customization;
using EndpointTemplates;
using NServiceBus.Envelope.CloudEvents;
using NServiceBus.Features;
using NServiceBus.Pipeline;
using NUnit.Framework;

// Q5: a routing context carries one message for all of its strategies, so the wrapper runs once per publish in both modes.
public class When_publishing_wrapped_event : NServiceBusAcceptanceTest
{
    [Test]
    public async Task Should_wrap_once_with_native_publish_subscribe()
    {
        var context = await Run(messageDriven: false);

        Assert(context, expectedStrategies: 1);
    }

    [Test]
    public async Task Should_wrap_once_with_message_driven_publish_subscribe()
    {
        var context = await Run(messageDriven: true);

        Assert(context, expectedStrategies: 2);
    }

    static Task<Context> Run(bool messageDriven) =>
        Scenario.Define<Context>(c => c.MessageDriven = messageDriven)
            .WithEndpoint<Publisher>(b => b.When(c => c.MessageDriven ? c.SubscribedCount == 2 : c.LocalSubscribeCount == 2, session => session.Publish(new OrderPlaced())))
            .WithEndpoint<Subscriber1>(b => b.When(async (session, c) =>
            {
                await session.Subscribe<OrderPlaced>();
                c.OnLocalSubscribe();
            }))
            .WithEndpoint<Subscriber2>(b => b.When(async (session, c) =>
            {
                await session.Subscribe<OrderPlaced>();
                c.OnLocalSubscribe();
            }))
            .Done(c => c.Received.Count == 2)
            .Run();

    static void Assert(Context context, int expectedStrategies)
    {
        using (NUnit.Framework.Assert.EnterMultipleScope())
        {
            NUnit.Framework.Assert.That(context.WrappedRoutingContexts, Is.EqualTo(1), "The wrapper ran once for the publish");
            NUnit.Framework.Assert.That(context.StrategiesOfWrappedContext, Is.EqualTo(expectedStrategies));
            NUnit.Framework.Assert.That(context.Received.Values.Select(r => r.Format), Is.All.EqualTo(CloudEventsIncomingFormat.JsonStructured));
            NUnit.Framework.Assert.That(context.Received.Values.Select(r => r.Id).Distinct().Count(), Is.EqualTo(1), "Every subscriber received the same CloudEvent id");
            NUnit.Framework.Assert.That(context.Received.Values.Select(r => r.Time).Distinct().Count(), Is.EqualTo(1), "Every subscriber received the same CloudEvent time");
        }
    }

    public class Context : ScenarioContext
    {
        public bool MessageDriven { get; set; }
        public ConcurrentDictionary<string, (string Format, string Id, string Time)> Received { get; } = new();
        public int SubscribedCount => subscribedCount;
        public int LocalSubscribeCount => localSubscribeCount;
        public void OnLocalSubscribe() => Interlocked.Increment(ref localSubscribeCount);
        public int WrappedRoutingContexts => wrappedRoutingContexts;
        public int StrategiesOfWrappedContext { get; set; }

        public void OnSubscribed() => Interlocked.Increment(ref subscribedCount);
        public void OnWrapped(int strategies)
        {
            _ = Interlocked.Increment(ref wrappedRoutingContexts);
            StrategiesOfWrappedContext = strategies;
        }

        int subscribedCount;
        int localSubscribeCount;
        int wrappedRoutingContexts;
    }

    static void UseMessageDrivenPubSubIfRequested(EndpointConfiguration c, Context context, bool isPublisher)
    {
        if (!context.MessageDriven)
        {
            return;
        }

        var transport = new AcceptanceTestingTransport(enableNativeDelayedDelivery: true, enableNativePublishSubscribe: false)
        {
            StorageLocation = Path.Combine(Path.GetTempPath(), "acc", TestContext.CurrentContext.Test.ID)
        };
        var routing = c.UseTransport(transport);
        if (!isPublisher)
        {
            routing.RegisterPublisher(typeof(OrderPlaced), Conventions.EndpointNamingConvention(typeof(Publisher)));
        }
    }

    public class Publisher : EndpointConfigurationBuilder
    {
        public Publisher() =>
            EndpointSetup<DefaultPublisher>((c, r) =>
            {
                var testContext = (Context)r.ScenarioContext;
                UseMessageDrivenPubSubIfRequested(c, testContext, isPublisher: true);
                c.EnableCloudEventsSending().WrapByDefault = true;
                c.OnEndpointSubscribed<Context>((_, ctx) => ctx.OnSubscribed());
                c.Pipeline.Register(new AfterWrapperStep("CountWrappedRoutingContexts", typeof(CountWrapped), _ => new CountWrapped(testContext)));
            }, metadata => metadata.RegisterSelfAsPublisherFor<OrderPlaced>(this));

        class CountWrapped(Context testContext) : Behavior<IRoutingContext>
        {
            public override Task Invoke(IRoutingContext context, Func<Task> next)
            {
                if (context.Message.Headers.GetValueOrDefault(Headers.ContentType) == "application/cloudevents+json")
                {
                    testContext.OnWrapped(context.RoutingStrategies.Count);
                }

                return next();
            }
        }
    }

    public class Subscriber1 : EndpointConfigurationBuilder
    {
        public Subscriber1() => EndpointSetup<DefaultServer>((c, r) =>
        {
            UseMessageDrivenPubSubIfRequested(c, (Context)r.ScenarioContext, isPublisher: false);
            c.DisableFeature<AutoSubscribe>();
        }, metadata => metadata.RegisterPublisherFor<OrderPlaced, Publisher>());

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<OrderPlaced>
        {
            public Task Handle(OrderPlaced message, IMessageHandlerContext context)
            {
                testContext.Received[nameof(Subscriber1)] = Record(context);
                return Task.CompletedTask;
            }
        }
    }

    public class Subscriber2 : EndpointConfigurationBuilder
    {
        public Subscriber2() => EndpointSetup<DefaultServer>((c, r) =>
        {
            UseMessageDrivenPubSubIfRequested(c, (Context)r.ScenarioContext, isPublisher: false);
            c.DisableFeature<AutoSubscribe>();
        }, metadata => metadata.RegisterPublisherFor<OrderPlaced, Publisher>());

        [Handler]
        public class Handler(Context testContext) : IHandleMessages<OrderPlaced>
        {
            public Task Handle(OrderPlaced message, IMessageHandlerContext context)
            {
                testContext.Received[nameof(Subscriber2)] = Record(context);
                return Task.CompletedTask;
            }
        }
    }

    static (string, string, string) Record(IMessageHandlerContext context) =>
        (context.MessageHeaders.GetValueOrDefault(CloudEventsIncomingFormat.HeaderName), context.MessageHeaders.GetValueOrDefault("id"), context.MessageHeaders.GetValueOrDefault("time"));

    public class OrderPlaced : IEvent;
}