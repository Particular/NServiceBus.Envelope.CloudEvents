namespace NServiceBus.Envelope.CloudEvents.Benchmarks;

using Extensibility;
using Pipeline;
using Routing;
using Transport;

sealed class FakePhysicalContext(string messageId, Dictionary<string, string> headers, ContextBag extensions) : IOutgoingPhysicalMessageContext
{
    public ReadOnlyMemory<byte> Body => ReadOnlyMemory<byte>.Empty;
    public IReadOnlyCollection<RoutingStrategy> RoutingStrategies => [];
    public void UpdateMessage(ReadOnlyMemory<byte> body) => throw new NotSupportedException();
    public string MessageId { get; } = messageId;
    public Dictionary<string, string> Headers { get; } = headers;
    public IServiceProvider Builder => throw new NotSupportedException();
    public ContextBag Extensions { get; } = extensions;
    public CancellationToken CancellationToken => CancellationToken.None;
    public Task Send(object message, SendOptions options) => throw new NotSupportedException();
    public Task Send<T>(Action<T> messageConstructor, SendOptions options) => throw new NotSupportedException();
    public Task Publish(object message, PublishOptions options) => throw new NotSupportedException();
    public Task Publish<T>(Action<T> messageConstructor, PublishOptions publishOptions) => throw new NotSupportedException();
}

sealed class FakeRoutingContext(OutgoingMessage message, IReadOnlyCollection<RoutingStrategy> routingStrategies, ContextBag extensions) : IRoutingContext
{
    public OutgoingMessage Message { get; } = message;
    public IReadOnlyCollection<RoutingStrategy> RoutingStrategies { get; set; } = routingStrategies;
    public IServiceProvider Builder => throw new NotSupportedException();
    public ContextBag Extensions { get; } = extensions;
    public CancellationToken CancellationToken => CancellationToken.None;
}