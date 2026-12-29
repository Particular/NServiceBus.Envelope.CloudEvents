namespace NServiceBus.Envelope.CloudEvents;

using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Extensibility;
using Logging;

class CloudEventAmqpBinaryConstants
{
    internal static readonly string[] HeaderPrefixes = ["cloudEvents:", "cloudEvents_"];
    internal const string TypeAttribute = "type";
    internal const string IdAttribute = "id";
    internal const string SourceAttribute = "source";
    internal const string TimeAttribute = "time";
    internal const string VersionAttribute = "specversion";
    internal const string ContentTypeHeader = "Content-Type";
    internal const string SupportedVersion = "1.0";
    internal const string NullLiteral = "null";

    internal static readonly string[] RequiredAttributes = [IdAttribute, SourceAttribute, TypeAttribute];
}

class CloudEventAmqpBinaryEnvelopeHandler(CloudEventsMetrics metrics, CloudEventsConfiguration config) : IEnvelopeHandler
{
    static readonly ILog Log = LogManager.GetLogger<CloudEventAmqpBinaryEnvelopeHandler>();

    // Prefixes applied ahead of time so the unwrap path builds no keys. Grouped per attribute so the first prefix
    // carrying the attribute decides it, the same way every other AMQP attribute is read.
    readonly string[][] messageTypeHeaderNames = config.MessageTypeAttributes
        .Select(attribute => CloudEventAmqpBinaryConstants.HeaderPrefixes.Select(prefix => prefix + attribute).ToArray())
        .ToArray();

    public Dictionary<string, string>? UnwrapEnvelope(string nativeMessageId, IDictionary<string, string> incomingHeaders,
        ReadOnlySpan<byte> incomingBody, ContextBag extensions, IBufferWriter<byte> bodyWriter)
    {
        var caseInsensitiveHeaders = ToCaseInsensitiveDictionary(incomingHeaders);
        if (!IsValidMessage(nativeMessageId, caseInsensitiveHeaders))
        {
            return null;
        }

        metrics.EnvelopeUnwrapped(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY);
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
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.MessageId], CloudEventAmqpBinaryConstants.IdAttribute, nativeMessageId);
        }

        headersCopy[Headers.ReplyToAddress] = ExtractSource(existingHeaders);
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ReplyToAddress], CloudEventAmqpBinaryConstants.SourceAttribute, nativeMessageId);
        }

        headersCopy[Headers.EnclosedMessageTypes] = ExtractType(existingHeaders);
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.EnclosedMessageTypes], CloudEventAmqpBinaryConstants.TypeAttribute, nativeMessageId);
        }

        if (TryGetCloudEventHeader(existingHeaders, CloudEventAmqpBinaryConstants.TimeAttribute, out var time)
            && !string.IsNullOrEmpty(time) && time != CloudEventAmqpBinaryConstants.NullLiteral)
        {
            /*
                 * If what comes in is something similar to "2018-04-05T17:31:00Z", compliant with the CloudEvents spec
                 * and ISO 8601, NServiceBus will not be happy and later in the pipeline there will be a parsing exception
                 */
            headersCopy[Headers.TimeSent] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.Parse(time, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.TimeSent], CloudEventAmqpBinaryConstants.TimeAttribute, nativeMessageId);
            }
        }
        else
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("No time extracted for messageId {0}", nativeMessageId);
            }
        }

        if (existingHeaders.TryGetValue(CloudEventAmqpBinaryConstants.ContentTypeHeader, out var contentType) && !string.IsNullOrWhiteSpace(contentType))
        {
            headersCopy[Headers.ContentType] = contentType;
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ContentType], CloudEventAmqpBinaryConstants.ContentTypeHeader, nativeMessageId);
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

    static string ExtractId(IDictionary<string, string> existingHeaders) => ExtractHeader(existingHeaders, CloudEventAmqpBinaryConstants.IdAttribute);

    string ExtractType(IDictionary<string, string> existingHeaders)
    {
        var cloudEventType = ExtractHeader(existingHeaders, CloudEventAmqpBinaryConstants.TypeAttribute);
        return config.GetEnclosedMessageTypes(cloudEventType, TryGetMessageTypeAttribute(existingHeaders));
    }

    string? TryGetMessageTypeAttribute(IDictionary<string, string> headers)
    {
        foreach (var candidateNames in messageTypeHeaderNames)
        {
            foreach (var name in candidateNames)
            {
                if (!headers.TryGetValue(name, out var value))
                {
                    continue;
                }

                if (!string.IsNullOrWhiteSpace(value) && value != CloudEventAmqpBinaryConstants.NullLiteral)
                {
                    return value;
                }

                // The attribute was found under this prefix, so the later prefix does not get to supply it.
                break;
            }
        }

        return null;
    }

    static string ExtractSource(IDictionary<string, string> existingHeaders) => ExtractHeader(existingHeaders, CloudEventAmqpBinaryConstants.SourceAttribute);

    static string ExtractHeader(IDictionary<string, string> existingHeaders, string attribute) =>
        TryGetCloudEventHeader(existingHeaders, attribute, out var value)
            ? value
            : throw new KeyNotFoundException($"Message does not carry the CloudEvents '{attribute}' attribute under any supported AMQP prefix.");

    static bool TryGetCloudEventHeader(IDictionary<string, string> headers, string attribute, [MaybeNullWhen(false)] out string value)
    {
        foreach (var prefix in CloudEventAmqpBinaryConstants.HeaderPrefixes)
        {
            if (headers.TryGetValue(prefix + attribute, out value))
            {
                return true;
            }
        }

        value = null;
        return false;
    }

    bool IsValidMessage(string nativeMessageId, IDictionary<string, string> headers)
    {
        if (!HasRequiredHeaders(nativeMessageId, headers))
        {
            metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY);
            return false;
        }

        if (TryGetCloudEventHeader(headers, CloudEventAmqpBinaryConstants.VersionAttribute, out var version))
        {
            if (version != CloudEventAmqpBinaryConstants.SupportedVersion)
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Unexpected CloudEvent version property value {0} for message {1}", version, nativeMessageId);
                }
                metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY, version);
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
            metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY, null);
        }

        return true;
    }

    static bool HasRequiredHeaders(string nativeMessageId, IDictionary<string, string> incomingHeaders)
    {
        foreach (var attribute in CloudEventAmqpBinaryConstants.RequiredAttributes)
        {
            if (!TryGetCloudEventHeader(incomingHeaders, attribute, out _))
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
