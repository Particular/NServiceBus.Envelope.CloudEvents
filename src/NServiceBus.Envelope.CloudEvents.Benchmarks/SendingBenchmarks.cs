namespace NServiceBus.Envelope.CloudEvents.Benchmarks;

using System.Text;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Extensibility;
using Routing;
using Transport;

// Spike: the per-send cost of the decision behavior plus the routing-stage wrapper. Every case builds the same contexts and
// message, so the differences are the behaviors' cost.
[MemoryDiagnoser]
public class SendingBenchmarks
{
    static readonly byte[] Body = Encoding.UTF8.GetBytes("""{"OrderId":"6a4b2c1d-0000-0000-0000-000000000000","Amount":42.5,"Lines":[{"Sku":"A-1","Quantity":2}]}""");
    static readonly Task<int> Completed = Task.FromResult(0);

    RecordWrapDecisionBehavior noWrapDecision = null!;
    CloudEventStructuredWrapperBehavior noWrapWrapper = null!;
    RecordWrapDecisionBehavior wrapDecision = null!;
    CloudEventStructuredWrapperBehavior wrapWrapper = null!;

    [GlobalSetup]
    public void Setup()
    {
        var receiving = new CloudEventsConfiguration();
        _ = receiving.EnableSending();
        var noWrap = receiving.Clone().Sending!;

        var wrapping = new CloudEventsConfiguration();
        wrapping.EnableSending().WrapByDefault = true;
        var wrap = wrapping.Clone().Sending!;

        noWrapDecision = new RecordWrapDecisionBehavior(noWrap);
        noWrapWrapper = new CloudEventStructuredWrapperBehavior(noWrap, "Sales");
        wrapDecision = new RecordWrapDecisionBehavior(wrap);
        wrapWrapper = new CloudEventStructuredWrapperBehavior(wrap, "Sales");
    }

    // The behaviors complete synchronously, so the benchmarks wait on the returned tasks without an async state machine.
    [Benchmark(Baseline = true)]
    public object WithoutSending() => CreateContexts();

    [Benchmark]
    public object SendingEnabledNotWrapped()
    {
        var (physical, routing) = CreateContexts();
        noWrapDecision.Invoke(physical, () => Completed).GetAwaiter().GetResult();
        noWrapWrapper.Invoke(routing, () => Completed).GetAwaiter().GetResult();
        return routing;
    }

    [Benchmark]
    public object Wrapped()
    {
        var (physical, routing) = CreateContexts();
        wrapDecision.Invoke(physical, () => Completed).GetAwaiter().GetResult();
        wrapWrapper.Invoke(routing, () => Completed).GetAwaiter().GetResult();
        return routing;
    }

    static (FakePhysicalContext, FakeRoutingContext) CreateContexts()
    {
        var headers = new Dictionary<string, string>
        {
            [Headers.MessageId] = "6a4b2c1d-0000-0000-0000-000000000001",
            [Headers.MessageIntent] = "Send",
            [Headers.ContentType] = "application/json",
            [Headers.EnclosedMessageTypes] = "Sales.Messages.OrderPlaced, Sales.Messages, Version=1.0.0.0, Culture=neutral, PublicKeyToken=null",
            [Headers.ConversationId] = "6a4b2c1d-0000-0000-0000-000000000002",
            [Headers.CorrelationId] = "6a4b2c1d-0000-0000-0000-000000000001",
            [Headers.ReplyToAddress] = "Sales",
            [Headers.OriginatingEndpoint] = "Sales",
            [Headers.OriginatingMachine] = "machine",
            ["$.diagnostics.originating.hostid"] = "host",
            [Headers.NServiceBusVersion] = "10.2.11",
            [Headers.TimeSent] = "2026-12-26 10:00:00:000000 Z"
        };

        // The routing context reads the decision through a parent bag, as in the pipeline.
        var physical = new FakePhysicalContext(headers[Headers.MessageId], headers, new ContextBag(new ContextBag(new ContextBag())));
        var routing = new FakeRoutingContext(new OutgoingMessage(headers[Headers.MessageId], headers, Body), [new UnicastRoutingStrategy("Billing")], new ContextBag(physical.Extensions));
        return (physical, routing);
    }

    public static void Main(string[] args) => BenchmarkSwitcher.FromAssembly(typeof(SendingBenchmarks).Assembly).Run(args);
}