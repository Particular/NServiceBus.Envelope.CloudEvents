namespace NServiceBus.AcceptanceTests.CloudEvents
{
    using AcceptanceTesting;
    using EndpointTemplates;
    using NServiceBus.Envelope.CloudEvents;
    using NServiceBus.Pipeline;
    using NUnit.Framework;
    using System.Reflection.PortableExecutable;
    using Transport;

    public class When_permissive_cloud_event_is_delayed_retried : NServiceBusAcceptanceTest
    {
        [Test]
        public async Task The_retry_is_unwrapped()
        {
            var context = await Scenario.Define<Context>()
                .WithEndpoint<Endpoint>(g => g.DoNotFailOnErrorMessages().When(b => b.SendLocal(new Envelope
                {
                    SpecVersion = "1.0",
                    Type = "com.example.thing",
                    Source = "/x",
                    Id = "abc",
                    Data = new Payload { Value = "hello" }
                })))
                .Done(c => c.Handled || c.FailedMessages.Any())
                .Run();

            TestContext.Out.WriteLine($"Attempts={context.Attempts} HeadersOnRetry={context.RetryHeaders}");
            Assert.That(context.Handled, Is.True, "The delayed retry should be unwrapped and handled");
        }

        class StripHeaders : IBehavior<IDispatchContext, IDispatchContext>
        {
            public Task Invoke(IDispatchContext context, Func<IDispatchContext, Task> next)
            {
                var headers = context.Operations.First().Message.Headers;
                if (headers.ContainsKey(Headers.EnclosedMessageTypes))
                {
                    // initial send: make it look like a native CloudEvent without Content-Type
                    headers.Clear();
                }

                return next(context);
            }
        }

        class CaptureNative(Context ctx) : IBehavior<ITransportReceiveContext, ITransportReceiveContext>
        {
            public Task Invoke(ITransportReceiveContext context, Func<ITransportReceiveContext, Task> next)
            {
                if (context.Message.Headers.ContainsKey(Headers.DelayedRetries))
                {
                    ctx.RetryHeaders = string.Join(",", context.Message.Headers.Keys);
                }

                return next(context);
            }
        }

        public class Context : ScenarioContext
        {
            public int Attempts;
            public bool Handled { get; set; }
            public string RetryHeaders { get; set; }
        }

        public class Endpoint : EndpointConfigurationBuilder
        {
            public Endpoint() =>
                EndpointSetup<DefaultServer>((c, r) =>
                {
                    var config = c.GetCloudEventsConfiguration();
                    config.TypeMappings.Add("com.example.thing", [typeof(Payload)]);
                    config.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!.EnvelopeHandlingMode = JsonStructureEnvelopeHandlingMode.Permissive;
                    c.Pipeline.Register(new StripHeaders(), "strip");
                    c.Pipeline.Register(new CaptureNative((Context)r.ScenarioContext), "capture");
                    var recoverability = c.Recoverability();
                    recoverability.Immediate(i => i.NumberOfRetries(0));
                    recoverability.Delayed(d => d.NumberOfRetries(1).TimeIncrease(TimeSpan.FromMilliseconds(100)));
                });

            [Handler]
            public class Handler(Context testContext) : IHandleMessages<Payload>
            {
                public Task Handle(Payload message, IMessageHandlerContext context)
                {
                    if (Interlocked.Increment(ref testContext.Attempts) == 1)
                    {
                        throw new SimulatedException("first attempt");
                    }

                    testContext.Handled = true;
                    return Task.CompletedTask;
                }
            }
        }

        public class Payload : IMessage
        {
            public string Value { get; set; }
        }

        public class Envelope : IMessage
        {
            public string SpecVersion { get; set; }
            public string Type { get; set; }
            public string Source { get; set; }
            public string Id { get; set; }
            public Payload Data { get; set; }
        }
    }
}