namespace NServiceBus.Envelope.CloudEvents;

using System.Buffers;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Pipeline;
using Routing;
using Transport;

sealed class CloudEventStructuredWrapperBehavior(CloudEventsSendingConfiguration configuration, string source) : Behavior<IRoutingContext>
{
    public const string StepId = "CloudEventsStructuredWrapper";

    public override Task Invoke(IRoutingContext context, Func<Task> next)
    {
        if (context.Extensions.TryGet<WrapDecision>(out var decision)
            && string.Equals(decision.MessageId, context.Message.MessageId, StringComparison.Ordinal)
            && ShouldWrap(decision, context))
        {
            var activity = Activity.Current;
            Wrap(context.Message, source, configuration.CloudEventType, activity?.IdFormat == ActivityIdFormat.W3C ? activity.Id : null, activity?.TraceStateString);
        }

        return next();
    }

    bool ShouldWrap(WrapDecision decision, IRoutingContext context)
    {
        if (decision.IsReply)
        {
            return decision.Option ?? (decision.ReplyFormat is not null);
        }

        if (decision.Option is { } option)
        {
            return option;
        }

        // A routing context has one message for all of its strategies, so a destination rule applies only to a send with one destination.
        if (decision.IsSend && configuration.HasDestinationRules && context.RoutingStrategies.Count == 1
            && context.RoutingStrategies.First() is UnicastRoutingStrategy strategy
            && strategy.Apply(context.Message.Headers) is UnicastAddressTag tag
            && configuration.DestinationRule(tag.Destination) is { } destinationRule)
        {
            return destinationRule;
        }

        return decision.MessageTypeRule ?? configuration.WrapByDefault;
    }

    internal static void Wrap(OutgoingMessage message, string source, Func<string, string> cloudEventType, string? traceParent, string? traceState)
    {
        var headers = message.Headers;
        var body = message.Body;
        var buffer = new ArrayBufferWriter<byte>(body.Length + 512);

        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("specversion", "1.0");
            writer.WriteString("id", headers.TryGetValue(Headers.MessageId, out var id) ? id : message.MessageId);
            writer.WriteString("source", source);
            writer.WriteString("type", headers.TryGetValue(Headers.EnclosedMessageTypes, out var types) ? cloudEventType(types) : "unknown");

            var time = headers.TryGetValue(Headers.TimeSent, out var timeSent) ? DateTimeOffsetHelper.ToDateTimeOffset(timeSent) : DateTimeOffset.UtcNow;
            writer.WriteString("time", time.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffffffZ", System.Globalization.CultureInfo.InvariantCulture));

            if (traceParent is not null)
            {
                writer.WriteString("traceparent", traceParent);
                if (!string.IsNullOrEmpty(traceState))
                {
                    writer.WriteString("tracestate", traceState);
                }
            }

            _ = headers.TryGetValue(Headers.ContentType, out var contentType);
            if (contentType is not null)
            {
                writer.WriteString("datacontenttype", contentType);
            }

            WriteData(writer, contentType, body.Span);
            writer.WriteEndObject();
        }

        RemoveHeadersThatMustNotLeak(headers);
        headers[Headers.ContentType] = CloudEventJsonStructuredConstants.SupportedContentType;
        message.UpdateBody(buffer.WrittenMemory);
    }

    // The JSON event format puts JSON data in data, text in a data string, and anything else in data_base64.
    // https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#31-handling-of-data
    static void WriteData(Utf8JsonWriter writer, string? contentType, ReadOnlySpan<byte> body)
    {
        if (body.IsEmpty)
        {
            writer.WriteNull("data");
        }
        else if (contentType is null || CloudEventJsonStructuredEnvelopeHandler.IsJsonMediaType(contentType))
        {
            writer.WritePropertyName("data");
            writer.WriteRawValue(body);
        }
        else if (IsTextMediaType(contentType))
        {
            writer.WriteString("data", Encoding.UTF8.GetString(body));
        }
        else
        {
            writer.WriteBase64String("data_base64", body);
        }
    }

    static bool IsTextMediaType(string contentType)
    {
        var mediaType = contentType.AsSpan();
        var parameters = mediaType.IndexOf(';');
        mediaType = (parameters >= 0 ? mediaType[..parameters] : mediaType).Trim();
        return mediaType.StartsWith("text/", StringComparison.OrdinalIgnoreCase)
               || mediaType.EndsWith("/xml", StringComparison.OrdinalIgnoreCase)
               || mediaType.EndsWith("+xml", StringComparison.OrdinalIgnoreCase);
    }

    // Keeps headers that NServiceBus does not own, such as user headers and trace context. The transport needs no NServiceBus header
    // other than the content type: the message ID and dispatch settings travel on the OutgoingMessage and DispatchProperties.
    static void RemoveHeadersThatMustNotLeak(Dictionary<string, string> headers)
    {
        List<string>? toRemove = null;
        foreach (var key in headers.Keys)
        {
            if (key.StartsWith("NServiceBus.", StringComparison.Ordinal) || key.StartsWith("$.diagnostics", StringComparison.Ordinal))
            {
                (toRemove ??= []).Add(key);
            }
        }

        if (toRemove is null)
        {
            return;
        }

        foreach (var key in toRemove)
        {
            _ = headers.Remove(key);
        }
    }
}