namespace NServiceBus.Envelope.CloudEvents;

using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Extensibility;
using Logging;

class CloudEventPubSubBinaryConstants
{
    internal const string AttributePrefix = "ce-";
    internal const string TypeAttribute = AttributePrefix + "type";
    internal const string IdAttribute = AttributePrefix + "id";
    internal const string SourceAttribute = AttributePrefix + "source";
    internal const string TimeAttribute = AttributePrefix + "time";
    internal const string VersionAttribute = AttributePrefix + "specversion";
    internal const string ContentTypeAttribute = "content-type";
    internal const string SupportedVersion = "1.0";
    internal const string NullLiteral = "null";

    internal static readonly string[] RequiredAttributes = [IdAttribute, SourceAttribute, TypeAttribute];
}

class CloudEventPubSubBinaryEnvelopeHandler(CloudEventsMetrics metrics, CloudEventsConfiguration config) : IEnvelopeHandler
{
    static readonly ILog Log = LogManager.GetLogger<CloudEventPubSubBinaryEnvelopeHandler>();

    public Dictionary<string, string>? UnwrapEnvelope(string nativeMessageId, IDictionary<string, string> incomingHeaders,
        ReadOnlySpan<byte> incomingBody, ContextBag extensions, IBufferWriter<byte> bodyWriter)
    {
        var caseInsensitiveHeaders = ToCaseInsensitiveDictionary(incomingHeaders);
        if (!HasRequiredAttributes(nativeMessageId, caseInsensitiveHeaders))
        {
            metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY);
            return null;
        }

        metrics.EnvelopeUnwrapped(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY);
        RecordVersion(nativeMessageId, caseInsensitiveHeaders);

        bodyWriter.Write(incomingBody);
        return ExtractHeaders(nativeMessageId, caseInsensitiveHeaders);
    }

    static Dictionary<string, string> ToCaseInsensitiveDictionary(IDictionary<string, string> incomingHeaders) =>
        incomingHeaders
            .ToDictionary(p => p.Key, p => p.Value,
                StringComparer.OrdinalIgnoreCase);

    Dictionary<string, string> ExtractHeaders(string nativeMessageId, IDictionary<string, string> existingHeaders)
    {
        var headersCopy = existingHeaders.ToDictionary(k => k.Key, k => k.Value);

        headersCopy[Headers.MessageId] = ExtractId(existingHeaders);
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.MessageId], CloudEventPubSubBinaryConstants.IdAttribute, nativeMessageId);
        }

        headersCopy[Headers.ReplyToAddress] = ExtractSource(existingHeaders);
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ReplyToAddress], CloudEventPubSubBinaryConstants.SourceAttribute, nativeMessageId);
        }

        var messageType = ExtractType(existingHeaders);
        headersCopy[Headers.EnclosedMessageTypes] = messageType.Value;
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", messageType.Value, messageType.Source, nativeMessageId);
        }

        if (existingHeaders.TryGetValue(CloudEventPubSubBinaryConstants.TimeAttribute, out var time) && !string.IsNullOrEmpty(time) && time != CloudEventPubSubBinaryConstants.NullLiteral)
        {
            /*
             * If what comes in is something similar to "2018-04-05T17:31:00Z", compliant with the CloudEvents spec
             * and ISO 8601, NServiceBus will not be happy and later in the pipeline there will be a parsing exception
             */
            headersCopy[Headers.TimeSent] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.Parse(time, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.TimeSent], CloudEventPubSubBinaryConstants.TimeAttribute, nativeMessageId);
            }
        }
        else
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("No time extracted for messageId {0}", nativeMessageId);
            }
        }

        if (existingHeaders.TryGetValue(CloudEventPubSubBinaryConstants.ContentTypeAttribute, out var contentType) && !string.IsNullOrWhiteSpace(contentType))
        {
            headersCopy[Headers.ContentType] = contentType;
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ContentType], CloudEventPubSubBinaryConstants.ContentTypeAttribute, nativeMessageId);
            }
        }
        else
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("No content type extracted for messageId {0}", nativeMessageId);
            }
        }

        return headersCopy;
    }

    (string Value, string Source) ExtractType(IDictionary<string, string> existingHeaders)
    {
        var cloudEventType = ExtractHeader(existingHeaders, CloudEventPubSubBinaryConstants.TypeAttribute);

        return TryGetMessageTypeAttribute(existingHeaders, out var attribute, out var value)
            ? (value, attribute)
            : (config.GetEnclosedMessageTypes(cloudEventType), CloudEventPubSubBinaryConstants.TypeAttribute);
    }

    bool TryGetMessageTypeAttribute(IDictionary<string, string> headers, [MaybeNullWhen(false)] out string attribute, [MaybeNullWhen(false)] out string value)
    {
        foreach (var candidate in config.MessageTypeAttributes)
        {
            if (headers.TryGetValue(candidate, out var found)
                && !string.IsNullOrWhiteSpace(found)
                && found != CloudEventPubSubBinaryConstants.NullLiteral)
            {
                attribute = candidate;
                value = found;
                return true;
            }
        }

        attribute = null;
        value = null;
        return false;
    }

    static string ExtractId(IDictionary<string, string> existingHeaders) =>
        ExtractHeader(existingHeaders, CloudEventPubSubBinaryConstants.IdAttribute);

    static string ExtractSource(IDictionary<string, string> existingHeaders) =>
        ExtractHeader(existingHeaders, CloudEventPubSubBinaryConstants.SourceAttribute);

    static string ExtractHeader(IDictionary<string, string> existingHeaders, string attribute) =>
        existingHeaders[attribute];

    void RecordVersion(string nativeMessageId, IDictionary<string, string> headers)
    {
        if (headers.TryGetValue(CloudEventPubSubBinaryConstants.VersionAttribute, out var version))
        {
            if (version != CloudEventPubSubBinaryConstants.SupportedVersion)
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Unexpected CloudEvent version property value {0} for message {1}", version, nativeMessageId);
                }
                metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY, version);
            }
            else
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Correct version field  for message {0}", nativeMessageId);
                }
            }
        }
        else
        {
            if (Log.IsWarnEnabled)
            {
                Log.WarnFormat("CloudEvent version property is missing for message id {0}", nativeMessageId);
            }
            metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY, null);
        }
    }

    static bool HasRequiredAttributes(string nativeMessageId, IDictionary<string, string> incomingHeaders)
    {
        foreach (var attribute in CloudEventPubSubBinaryConstants.RequiredAttributes)
        {
            if (!incomingHeaders.ContainsKey(attribute))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Message {0} has no property {1}", nativeMessageId, attribute);
                }

                return false;
            }
        }

        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Message {0} has all required properties", nativeMessageId);
        }

        return true;
    }
}
