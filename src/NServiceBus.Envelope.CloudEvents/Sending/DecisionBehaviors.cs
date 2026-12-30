namespace NServiceBus.Envelope.CloudEvents;

using Pipeline;
using Transport;

sealed class ReplyInIncomingFormatBehavior : Behavior<IOutgoingReplyContext>
{
    public override Task Invoke(IOutgoingReplyContext context, Func<Task> next)
    {
        if (context.Extensions.TryGet<IncomingMessage>(out var incoming)
            && incoming.Headers.TryGetValue(CloudEventsIncomingFormat.HeaderName, out var format))
        {
            context.Extensions.Set(new ReplyInIncomingFormat(format));
        }

        return next();
    }
}

// Runs after serialization and the transport message mutators, so NServiceBus.EnclosedMessageTypes names the type that is sent.
sealed class RecordWrapDecisionBehavior(CloudEventsSendingConfiguration configuration) : Behavior<IOutgoingPhysicalMessageContext>
{
    public override Task Invoke(IOutgoingPhysicalMessageContext context, Func<Task> next)
    {
        var headers = context.Headers;
        if (headers.ContainsKey(Headers.ControlMessageHeader) || !headers.TryGetValue(Headers.EnclosedMessageTypes, out var enclosedMessageTypes))
        {
            return next();
        }

        _ = headers.TryGetValue(Headers.MessageIntent, out var intent);
        var isReply = intent == nameof(MessageIntent.Reply);
        bool? option = context.Extensions.TryGet<WrapOption>(out var wrapOption) ? wrapOption.Wrap : null;
        var replyFormat = isReply && context.Extensions.TryGet<ReplyInIncomingFormat>(out var incoming) ? incoming.Format : null;
        var messageTypeRule = isReply ? null : configuration.MessageTypeRule(enclosedMessageTypes);

        context.Extensions.Set(new WrapDecision(context.MessageId, intent == nameof(MessageIntent.Send), option, messageTypeRule, replyFormat, isReply));
        return next();
    }
}