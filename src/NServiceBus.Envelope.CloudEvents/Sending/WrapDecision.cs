namespace NServiceBus.Envelope.CloudEvents;

sealed class WrapOption(bool wrap)
{
    public bool Wrap { get; } = wrap;

    public static readonly WrapOption Enabled = new(true);
    public static readonly WrapOption Disabled = new(false);
}

// Set by the reply-stage behavior when the incoming message arrived as a CloudEvent.
sealed class ReplyInIncomingFormat(string format)
{
    public string Format { get; } = format;
}

// Recorded in the outgoing physical message context. Routing contexts read it through the parent bag chain,
// so the message ID guards against routing contexts created for another message in the same chain.
sealed record WrapDecision(string MessageId, bool IsSend, bool? Option, bool? MessageTypeRule, string? ReplyFormat, bool IsReply);