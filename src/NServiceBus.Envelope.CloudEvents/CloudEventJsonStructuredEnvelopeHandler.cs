namespace NServiceBus.Envelope.CloudEvents;

using System.Buffers;
using System.Buffers.Text;
using System.Collections.ObjectModel;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Extensibility;
using Logging;

static class CloudEventJsonStructuredConstants
{
    internal const string TypeProperty = "type";
    internal const string DataContentTypeProperty = "datacontenttype";
    internal const string DataProperty = "data";
    internal const string DataBase64Property = "data_base64";
    internal const string IdProperty = "id";
    internal const string SourceProperty = "source";
    internal const string TimeProperty = "time";
    internal const string VersionProperty = "specversion";
    internal const string SupportedVersion = "1.0";
    internal const string SupportedContentType = "application/cloudevents+json";
    internal const string JsonContentType = "application/json";
    internal const string NullLiteral = "null";

    internal static readonly HashSet<string> HeadersToIgnore = [DataProperty, DataBase64Property];
}

class CloudEventPropertyValue
{
    public JsonValueKind ValueKind { get; init; }
    public string? StringValue { get; init; }
    public int RawStart { get; init; }
    public int RawLength { get; init; }

    public string GetString() => StringValue ?? throw new InvalidOperationException("Value is not a string");
    public string GetRawText(ReadOnlySpan<byte> json) => Encoding.UTF8.GetString(json.Slice(RawStart, RawLength));
}

class CloudEventProperties
{
    readonly Dictionary<string, CloudEventPropertyValue> properties = new(StringComparer.OrdinalIgnoreCase);

    public void Add(string name, CloudEventPropertyValue value) => properties[name] = value;

    public bool TryGetValue(string key, [MaybeNullWhen(false)] out CloudEventPropertyValue value) =>
        properties.TryGetValue(key, out value);

    public bool ContainsKey(string key) => properties.ContainsKey(key);

    public CloudEventPropertyValue this[string key] => properties[key];

    public IEnumerable<KeyValuePair<string, CloudEventPropertyValue>> Properties => properties;
}

class CloudEventJsonStructuredEnvelopeHandler(CloudEventsMetrics metrics, CloudEventsConfiguration config) : IEnvelopeHandler
{
    static readonly ILog Log = LogManager.GetLogger<CloudEventJsonStructuredEnvelopeHandler>();

    public Dictionary<string, string>? UnwrapEnvelope(string nativeMessageId, IDictionary<string, string> incomingHeaders, ReadOnlySpan<byte> incomingBody, ContextBag extensions, IBufferWriter<byte> bodyWriter)
    {
        CloudEventProperties? receivedCloudEvent = config.IsStrictJsonStructuredHandling
            ? StrictHandler.DeserializeOrThrow(nativeMessageId, incomingHeaders, incomingBody, config.ContentTypeHeaders, metrics)
            : PermissiveHandler.DeserializeOrThrow(nativeMessageId, incomingHeaders, incomingBody, config.ShouldUnwrapInPermissiveMode, metrics);

        if (receivedCloudEvent == null)
        {
            return null;
        }

        ExtractBody(nativeMessageId, receivedCloudEvent, incomingBody, bodyWriter);
        return ExtractHeaders(nativeMessageId, incomingHeaders, receivedCloudEvent, incomingBody);
    }

    static CloudEventProperties? ParseCloudEventJson(ReadOnlySpan<byte> json)
    {
        var reader = new Utf8JsonReader(json);

        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return null;
        }

        var properties = new CloudEventProperties();

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                break;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                continue;
            }

            var propertyName = reader.GetString();
            if (propertyName == null)
            {
                continue;
            }

            // Normalize to lowercase for case-insensitive matching
            propertyName = propertyName.ToLowerInvariant();

            reader.Read();

            var valueKind = reader.TokenType switch
            {
                JsonTokenType.String => JsonValueKind.String,
                JsonTokenType.Number => JsonValueKind.Number,
                JsonTokenType.True => JsonValueKind.True,
                JsonTokenType.False => JsonValueKind.False,
                JsonTokenType.Null => JsonValueKind.Null,
                JsonTokenType.StartObject => JsonValueKind.Object,
                JsonTokenType.StartArray => JsonValueKind.Array,
                JsonTokenType.None => JsonValueKind.Undefined,
                JsonTokenType.Comment => JsonValueKind.Undefined,
                JsonTokenType.EndObject => JsonValueKind.Undefined,
                JsonTokenType.EndArray => JsonValueKind.Undefined,
                JsonTokenType.PropertyName => JsonValueKind.Undefined,
                _ => JsonValueKind.Undefined
            };

            CloudEventPropertyValue value = valueKind switch
            {
                JsonValueKind.String => CaptureStringValue(ref reader),
                JsonValueKind.Object or JsonValueKind.Array => CaptureComplexValue(ref reader, valueKind),
                JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null or JsonValueKind.Undefined => CapturePrimitiveValue(ref reader, valueKind),
                _ => CapturePrimitiveValue(ref reader, valueKind)
            };

            properties.Add(propertyName, value);
        }

        return properties;
    }

    static CloudEventPropertyValue CaptureComplexValue(ref Utf8JsonReader reader, JsonValueKind valueKind)
    {
        // Capture the raw JSON for complex types
        var startPosition = reader.TokenStartIndex;
        var depth = reader.CurrentDepth;

        // Skip the entire object/array
        while (reader.Read() && reader.CurrentDepth > depth)
        {
        }

        return new CloudEventPropertyValue
        {
            ValueKind = valueKind,
            RawStart = (int)startPosition,
            RawLength = (int)(reader.TokenStartIndex + reader.ValueSpan.Length - startPosition)
        };
    }

    // Utf8JsonReader.ValueSpan excludes the surrounding quotes of a string token, so the length adds them back to keep
    // the raw token valid JSON with the source's own escaping.
    static CloudEventPropertyValue CaptureStringValue(ref Utf8JsonReader reader)
    {
        return new CloudEventPropertyValue
        {
            ValueKind = JsonValueKind.String,
            StringValue = reader.GetString(),
            RawStart = (int)reader.TokenStartIndex,
            RawLength = reader.ValueSpan.Length + 2
        };
    }

    static CloudEventPropertyValue CapturePrimitiveValue(ref Utf8JsonReader reader, JsonValueKind valueKind)
    {
        return new CloudEventPropertyValue
        {
            ValueKind = valueKind,
            StringValue = valueKind switch
            {
                JsonValueKind.Number => reader.GetDouble().ToString(),
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                JsonValueKind.Undefined or JsonValueKind.Object or JsonValueKind.Array or JsonValueKind.String or JsonValueKind.Null => reader.GetString(),
                _ => reader.GetString()
            },
            RawStart = (int)reader.TokenStartIndex,
            RawLength = reader.ValueSpan.Length
        };
    }

    Dictionary<string, string> ExtractHeaders(string nativeMessageId, IDictionary<string, string> existingHeaders,
        CloudEventProperties receivedCloudEvent, ReadOnlySpan<byte> json)
    {
        var headersCopy = existingHeaders.ToDictionary(k => k.Key, k => k.Value);

        foreach (var kvp in receivedCloudEvent.Properties)
        {
            if (
                CloudEventJsonStructuredConstants.HeadersToIgnore.Contains(kvp.Key)
                || kvp.Value.ValueKind == JsonValueKind.Undefined
                || kvp.Value.ValueKind == JsonValueKind.Null
            )
            {
                continue;
            }

            headersCopy[kvp.Key] = kvp.Value.ValueKind == JsonValueKind.String
                ? kvp.Value.GetString()
                : kvp.Value.GetRawText(json);

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[kvp.Key], kvp.Key, nativeMessageId);
            }
        }

        if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.IdProperty, out var id))
        {
            headersCopy[Headers.MessageId] = id;
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.MessageId], CloudEventJsonStructuredConstants.IdProperty, nativeMessageId);
            }
        }

        if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.SourceProperty, out var source))
        {
            headersCopy[Headers.ReplyToAddress] = source;
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ReplyToAddress], CloudEventJsonStructuredConstants.SourceProperty, nativeMessageId);
            }
        }

        headersCopy[Headers.EnclosedMessageTypes] = ExtractType(receivedCloudEvent);
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.EnclosedMessageTypes], CloudEventJsonStructuredConstants.TypeProperty, nativeMessageId);
        }

        if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.TimeProperty, out var timeValue)
            && !string.IsNullOrEmpty(timeValue) && timeValue != CloudEventJsonStructuredConstants.NullLiteral)
        {
            /*
             * If what comes in is something similar to "2018-04-05T17:31:00Z", compliant with the CloudEvents spec
             * and ISO 8601, NServiceBus will not be happy and later in the pipeline there will be a parsing exception
             */
            headersCopy[Headers.TimeSent] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.Parse(timeValue, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.TimeSent], CloudEventJsonStructuredConstants.TimeProperty, nativeMessageId);
            }
        }
        else
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("No time extracted for messageId {0}", nativeMessageId);
            }
        }

        if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.DataContentTypeProperty, out var dataContentType))
        {
            headersCopy[Headers.ContentType] = dataContentType;
        }
        else
        {
            headersCopy[Headers.ContentType] = CloudEventJsonStructuredConstants.JsonContentType;
        }
        if (Log.IsDebugEnabled)
        {
            Log.DebugFormat("Extracted {0} for {1} field for messageId {2}", headersCopy[Headers.ContentType], CloudEventJsonStructuredConstants.DataContentTypeProperty, nativeMessageId);
        }

        return headersCopy;
    }

    string ExtractType(CloudEventProperties receivedCloudEvent)
    {
        var cloudEventType = receivedCloudEvent[CloudEventJsonStructuredConstants.TypeProperty].GetString();
        return config.GetEnclosedMessageTypes(cloudEventType);
    }

    static void ExtractBody(string nativeMessageId, CloudEventProperties receivedCloudEvent, ReadOnlySpan<byte> json, IBufferWriter<byte> bodyWriter)
    {
        if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.DataBase64Property, out var base64Body))
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracting inner body from {0} for message {1}", CloudEventJsonStructuredConstants.DataBase64Property, nativeMessageId);
            }
            var bytes = Convert.FromBase64String(base64Body);
            bodyWriter.Write(bytes);
            return;
        }

        if (receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.DataProperty, out var data))
        {
            // An empty body makes Core skip deserialization, so the event would be acknowledged without a handler running
            if (data.ValueKind == JsonValueKind.Null)
            {
                throw new NotSupportedException($"Message {nativeMessageId} has a null {CloudEventJsonStructuredConstants.DataProperty} property, so there is no body to create a message from");
            }

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Extracting inner body from {0} for message {1}", CloudEventJsonStructuredConstants.DataProperty, nativeMessageId);
            }

            if (TryGetHeader(receivedCloudEvent, CloudEventJsonStructuredConstants.DataContentTypeProperty, out var dataContentType)
                && !IsJsonMediaType(dataContentType))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Passing inner body as text for message {0}", nativeMessageId);
                }
                var bytes = Encoding.UTF8.GetBytes(data.GetString());
                bodyWriter.Write(bytes);
                return;
            }

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Passing inner body as JSON for message {0}", nativeMessageId);
            }
            if (data.ValueKind is not JsonValueKind.Undefined and not JsonValueKind.Null)
            {
                bodyWriter.Write(json.Slice(data.RawStart, data.RawLength));
                return;
            }
        }

        throw new NotSupportedException($"Message {nativeMessageId} has no {CloudEventJsonStructuredConstants.DataProperty} or {CloudEventJsonStructuredConstants.DataBase64Property} value, so there is no body to create a message from");
    }

    // A media type declares JSON when, stripped of its parameters, its subtype is "json" or ends with "+json", per
    // https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#31-handling-of-data
    static bool IsJsonMediaType(string dataContentType)
    {
        var mediaType = dataContentType.AsSpan();
        var parametersStart = mediaType.IndexOf(';');

        if (parametersStart >= 0)
        {
            mediaType = mediaType[..parametersStart];
        }

        mediaType = mediaType.Trim();
        var subtypeSeparator = mediaType.IndexOf('/');
        var subtype = subtypeSeparator >= 0 ? mediaType[(subtypeSeparator + 1)..] : mediaType;

        return subtype.Equals("json", StringComparison.OrdinalIgnoreCase)
               || subtype.EndsWith("+json", StringComparison.OrdinalIgnoreCase);
    }

    static bool HasData(CloudEventProperties receivedCloudEvent) =>
        receivedCloudEvent.ContainsKey(CloudEventJsonStructuredConstants.DataProperty)
        || (receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.DataBase64Property, out var dataBase64)
            && dataBase64.ValueKind is not JsonValueKind.Null and not JsonValueKind.Undefined);

    static string? FindInvalidDataContent(CloudEventProperties receivedCloudEvent)
    {
        var hasData = receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.DataProperty, out var data);
        var hasDataBase64 = receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.DataBase64Property, out var dataBase64)
            && dataBase64.ValueKind is not JsonValueKind.Null and not JsonValueKind.Undefined;

        if (hasData && hasDataBase64)
        {
            return $"has both a {CloudEventJsonStructuredConstants.DataProperty} and a {CloudEventJsonStructuredConstants.DataBase64Property} property";
        }

        if (hasDataBase64 && (dataBase64!.ValueKind != JsonValueKind.String || !Base64.IsValid(dataBase64.GetString())))
        {
            return $"has a {CloudEventJsonStructuredConstants.DataBase64Property} property that is not a base64 string";
        }

        if (!receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.DataContentTypeProperty, out var dataContentType)
            || dataContentType.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        if (dataContentType.ValueKind != JsonValueKind.String)
        {
            return $"has a {CloudEventJsonStructuredConstants.DataContentTypeProperty} property that is not a string";
        }

        if (hasData
            && data!.ValueKind is not JsonValueKind.String and not JsonValueKind.Null
            && !IsJsonMediaType(dataContentType.GetString()))
        {
            return $"has a {CloudEventJsonStructuredConstants.DataProperty} property that is not a string, and its {CloudEventJsonStructuredConstants.DataContentTypeProperty} does not declare JSON";
        }

        return null;
    }

    static bool TryGetHeader(CloudEventProperties receivedCloudEvent, string header, [MaybeNullWhen(false)] out string result)
    {
        if (receivedCloudEvent.TryGetValue(header, out var value)
            && value.ValueKind != JsonValueKind.Undefined
            && value.ValueKind != JsonValueKind.Null)
        {
            result = value.GetString();
            return true;
        }

        result = null;
        return false;
    }

    static class StrictHandler
    {
        static readonly string[] RequiredProperties = [
            CloudEventJsonStructuredConstants.IdProperty,
            CloudEventJsonStructuredConstants.SourceProperty,
            CloudEventJsonStructuredConstants.TypeProperty
        ];

        internal static CloudEventProperties? DeserializeOrThrow(string nativeMessageId,
            IDictionary<string, string> incomingHeaders,
            ReadOnlySpan<byte> body, IReadOnlySet<string> contentTypeHeaders, CloudEventsMetrics metrics)
        {
            if (!HasCorrectContentTypeHeader(incomingHeaders, contentTypeHeaders))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Message {0} has incorrect CloudEvents JSON Structured Content-Type header and won't be unwrapped", nativeMessageId);
                }
                return null;
            }

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Message {0} has correct CloudEvents JSON Structured Content-Type header and will be unwrapped", nativeMessageId);
            }
            metrics.EnvelopeUnwrapped(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);

            CloudEventProperties? receivedCloudEvent;
            try
            {
                receivedCloudEvent = ParseCloudEventJson(body);
            }
            catch (Exception e)
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Couldn't deserialize body of the message {0}: {1}", nativeMessageId, e);
                }
                metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);
                throw;
            }

            if (receivedCloudEvent == null)
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Deserialized unexpected body of the message {0}", nativeMessageId);
                }
                metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);
                throw new NotSupportedException("Couldn't deserialize the message into a cloud event");
            }

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Message {0} has been deserialized correctly", nativeMessageId);
            }

            ThrowIfInvalidCloudEventAndRecordMetrics(nativeMessageId, receivedCloudEvent, metrics);
            return receivedCloudEvent;
        }

        static bool HasCorrectContentTypeHeader(IDictionary<string, string> incomingHeaders, IReadOnlySet<string> contentTypeHeaders)
        {
            foreach (var header in incomingHeaders)
            {
                if (contentTypeHeaders.Contains(header.Key)
                    && header.Value?.Contains(CloudEventJsonStructuredConstants.SupportedContentType, StringComparison.OrdinalIgnoreCase) == true)
                {
                    return true;
                }
            }

            return false;
        }

        static void ThrowIfInvalidCloudEventAndRecordMetrics(string nativeMessageId,
            CloudEventProperties receivedCloudEvent, CloudEventsMetrics metrics)
        {
            foreach (var property in RequiredProperties)
            {
                if (!receivedCloudEvent.ContainsKey(property))
                {
                    if (Log.IsWarnEnabled)
                    {
                        Log.WarnFormat("Message {0} lacks required {1} property", nativeMessageId, property);
                    }
                    metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);
                    throw new NotSupportedException($"Message {nativeMessageId} lacks {property} property");
                }
            }

            if (!receivedCloudEvent.ContainsKey(CloudEventJsonStructuredConstants.DataBase64Property) &&
                !receivedCloudEvent.ContainsKey(CloudEventJsonStructuredConstants.DataProperty))
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Message {0} lacks both {1} and {2} property", nativeMessageId, CloudEventJsonStructuredConstants.DataProperty, CloudEventJsonStructuredConstants.DataBase64Property);
                }
                metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);
                throw new NotSupportedException($"Message {nativeMessageId} lacks both {CloudEventJsonStructuredConstants.DataProperty} and {CloudEventJsonStructuredConstants.DataBase64Property} property");
            }

            if (FindInvalidDataContent(receivedCloudEvent) is { } invalidDataContent)
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("Message {0} {1}", nativeMessageId, invalidDataContent);
                }
                metrics.MessageInvalid(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT);
                throw new NotSupportedException($"Message {nativeMessageId} {invalidDataContent}");
            }

            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Message {0} has all the required fields", nativeMessageId);
            }

            if (receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.VersionProperty, out var version))
            {
                var versionValue = version.GetString();

                if (versionValue != CloudEventJsonStructuredConstants.SupportedVersion)
                {
                    if (Log.IsWarnEnabled)
                    {
                        Log.WarnFormat("Unexpected CloudEvent version property value {0} for message {1}", versionValue, nativeMessageId);
                    }
                    metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT, versionValue);
                }
                else
                {
                    if (Log.IsDebugEnabled)
                    {
                        Log.DebugFormat("Message {0} has correct version field", nativeMessageId);
                    }
                }
            }
            else
            {
                if (Log.IsWarnEnabled)
                {
                    Log.WarnFormat("CloudEvent version property is missing for message id {0}", nativeMessageId);
                }
                metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT, null);
            }
        }
    }

    static class PermissiveHandler
    {
        internal static CloudEventProperties? DeserializeOrThrow(string nativeMessageId,
            IDictionary<string, string> incomingHeaders,
            ReadOnlySpan<byte> body, Func<IReadOnlyDictionary<string, string>, bool> shouldUnwrap, CloudEventsMetrics metrics)
        {
            var readOnlyHeaders = incomingHeaders as IReadOnlyDictionary<string, string> ?? new ReadOnlyDictionary<string, string>(incomingHeaders);

            if (!shouldUnwrap(readOnlyHeaders))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Message {0} was rejected by the configured {1} predicate and won't be unwrapped as a CloudEvent", nativeMessageId, nameof(CloudEventJsonStructuredEnvelopeUnwrapper.ShouldUnwrapInPermissiveMode));
                }

                return null;
            }

            metrics.EnvelopeUnwrapped(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_PERMISSIVE);

            CloudEventProperties? receivedCloudEvent;
            try
            {
                receivedCloudEvent = ParseCloudEventJson(body);
            }
            catch (Exception e)
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Couldn't deserialize body of the message {0}: {1}", nativeMessageId, e);
                }

                return null;
            }

            if (receivedCloudEvent == null)
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Deserialized unexpected body of the message {0}", nativeMessageId);
                }
                return null;
            }

            if (!receivedCloudEvent.ContainsKey(CloudEventJsonStructuredConstants.TypeProperty))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("No type field for the message {0}", nativeMessageId);
                }
                return null;
            }

            if (!HasData(receivedCloudEvent))
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("No {0} or {1} field for the message {2}", CloudEventJsonStructuredConstants.DataProperty, CloudEventJsonStructuredConstants.DataBase64Property, nativeMessageId);
                }
                return null;
            }

            if (FindInvalidDataContent(receivedCloudEvent) is { } invalidDataContent)
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Message {0} {1}", nativeMessageId, invalidDataContent);
                }
                return null;
            }

            RecordMetrics(nativeMessageId, receivedCloudEvent, metrics);

            return receivedCloudEvent;
        }

        static void RecordMetrics(string nativeMessageId, CloudEventProperties receivedCloudEvent,
            CloudEventsMetrics metrics)
        {
            if (Log.IsDebugEnabled)
            {
                Log.DebugFormat("Received correct payload for the message {0}", nativeMessageId);
            }

            if (receivedCloudEvent.TryGetValue(CloudEventJsonStructuredConstants.VersionProperty, out var version))
            {
                var versionValue = version.GetString();

                if (versionValue != CloudEventJsonStructuredConstants.SupportedVersion)
                {
                    metrics.VersionMismatch(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_PERMISSIVE, versionValue);

                    if (Log.IsWarnEnabled)
                    {
                        Log.WarnFormat("Unexpected CloudEvent version property value {0} for message {1}",
                            versionValue, receivedCloudEvent[CloudEventJsonStructuredConstants.IdProperty].GetString());
                    }
                }
                else
                {
                    if (Log.IsDebugEnabled)
                    {
                        Log.DebugFormat("Received correct version property value for the message {0}", nativeMessageId);
                    }
                }
            }
            else
            {
                if (Log.IsDebugEnabled)
                {
                    Log.DebugFormat("Missing version property value for the message {0}", nativeMessageId);
                }
            }
        }
    }
}