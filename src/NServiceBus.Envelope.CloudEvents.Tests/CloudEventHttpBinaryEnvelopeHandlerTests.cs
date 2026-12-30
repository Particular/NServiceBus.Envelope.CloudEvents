namespace NServiceBus.Envelope.CloudEvents.Tests;

using System.Buffers;
using System.Text;
using System.Text.Json;
using Extensibility;
using Fakes;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using NUnit.Framework;

[TestFixture]
class CloudEventHttpBinaryEnvelopeHandlerTests
{
    internal required TestMeterFactory MeterFactory;
    internal required string TestEndpointName;
    internal required string NativeMessageId;
    internal required Dictionary<string, string?> NativeHeaders;
    internal required ReadOnlyMemory<byte> Body;
    internal required CloudEventHttpBinaryEnvelopeHandler EnvelopeHandler;
    internal required MetricCollector<long> InvalidMessageCounter;
    internal required MetricCollector<long> UnexpectedVersionCounter;
    internal required MetricCollector<long> AttemptCounter;
    internal required CloudEventsConfiguration cloudEventsConfiguration;

    class MyEvent
    {
    }

    [SetUp]
    public void SetUp()
    {
        NativeMessageId = Guid.NewGuid().ToString();
        NativeHeaders = new Dictionary<string, string?>
        {
            ["ce-type"] = "com.example.someevent",
            ["ce-source"] = "/mycontext",
            ["ce-id"] = NativeMessageId,
            ["ce-time"] = "2023-10-10T10:00:00Z",
            ["ce-specversion"] = "1.0",
            [Headers.EnclosedMessageTypes] = "TypeSetByTheTransport"
        };
        cloudEventsConfiguration = new CloudEventsConfiguration
        {
            TypeMappings =
            {
                { "com.example.someevent", [typeof(MyEvent)] }
            }
        };
        Body = new ReadOnlyMemory<byte>(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new Dictionary<string, object>
        {
            ["some_other_property"] = "some_other_value",
            ["data"] = "{}",
        })));
        TestEndpointName = "testEndpointName";
        MeterFactory = new();

        AttemptCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.unwrapping_attempt");

        InvalidMessageCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.invalid_message");

        UnexpectedVersionCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.unexpected_version");

        EnvelopeHandler = new CloudEventHttpBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    [Test]
    public void Should_unmarshal_regular_message()
    {
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Body.Span));
        });
    }

    [Test]
    public void Should_ignore_missing_time()
    {
        NativeHeaders.Remove("time");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_empty_time()
    {
        NativeHeaders["time"] = "";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_null_time()
    {
        NativeHeaders["time"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_string_null_time()
    {
        NativeHeaders["time"] = "null";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_without_version()
    {
        NativeHeaders.Remove("ce-specversion");
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.HTTP_BINARY));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("missing"));
        });
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_with_unrecognized_version()
    {
        NativeHeaders["ce-specversion"] = "wrong";
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.HTTP_BINARY));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("wrong"));
        });
    }

    [Test]
    [TestCase("ce-type")]
    [TestCase("ce-id")]
    [TestCase("ce-source")]
    public void Should_return_null_when_property_is_missing(string property)
    {
        NativeHeaders.Remove(property);

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    [TestCase("ce-type")]
    [TestCase("ce-id")]
    [TestCase("ce-source")]
    public void Should_record_invalid_message_metric_when_property_is_missing(string property)
    {
        NativeHeaders.Remove(property);
        RunEnvelopHandlerTest();

        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.HTTP_BINARY));
        });
    }

    [Test]
    [TestCase("Content-Type")]
    [TestCase("content-type")]
    [TestCase("CONTENT-TYPE")]
    public void Should_map_the_content_type_header_to_the_nservicebus_content_type(string headerName)
    {
        NativeHeaders[headerName] = "application/vnd.example+json";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/vnd.example+json"));
    }

    [Test]
    public void Should_not_set_content_type_when_no_content_type_header_is_present()
    {
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers.ContainsKey(Headers.ContentType), Is.False);
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase(null)]
    public void Should_ignore_an_empty_content_type_header(string? value)
    {
        NativeHeaders["Content-Type"] = value;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers.ContainsKey(Headers.ContentType), Is.False);
    }

    [Test]
    public void Should_keep_content_type_parameters_and_the_original_header()
    {
        NativeHeaders["content-type"] = "application/vnd.example+json; charset=utf-8";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/vnd.example+json; charset=utf-8"));
            Assert.That(actual.Headers["content-type"], Is.EqualTo("application/vnd.example+json; charset=utf-8"));
        });
    }

    [Test]
    public void Should_replace_the_content_type_the_transport_set()
    {
        NativeHeaders[Headers.ContentType] = "application/json";
        NativeHeaders["Content-Type"] = "application/vnd.example+xml";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/vnd.example+xml"));
    }

    [Test]
    public void Should_percent_decode_the_mapped_attributes()
    {
        NativeHeaders["ce-id"] = "id%20%C3%A4";
        NativeHeaders["ce-source"] = "/my%20context";
        NativeHeaders["ce-type"] = "com.example.some%22event%22";
        cloudEventsConfiguration.TypeMappings.Add("com.example.some\"event\"", [typeof(MyEvent)]);
        EnvelopeHandler = new CloudEventHttpBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo("id ä"));
            Assert.That(actual.Headers[Headers.ReplyToAddress], Is.EqualTo("/my context"));
            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
        });
    }

    [Test]
    public void Should_percent_decode_the_time_and_specversion()
    {
        NativeHeaders["ce-time"] = "2023-10-10T10:00:00%2B00:00";
        NativeHeaders["ce-specversion"] = "%31.0";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.TimeSent], Is.EqualTo("2023-10-10 10:00:00:000000 Z"));
            Assert.That(UnexpectedVersionCounter.GetMeasurementSnapshot(), Is.Empty);
        });
    }

    [Test]
    [TestCase("mynewfile.jpg", "mynewfile.jpg")]
    [TestCase("my%20new%20file%20%C3%A4.jpg", "my new file ä.jpg")]
    [TestCase("%F0%9F%98%80", "\U0001F600")]
    [TestCase("100%25", "100%")]
    [TestCase("%2541", "%41")]
    [TestCase("%41%62c", "Abc")]
    [TestCase("%c3%a4", "ä")]
    [TestCase("a+b", "a+b")]
    [TestCase("\"my new file.jpg\"", "my new file.jpg")]
    [TestCase("\"a \\\"quoted\\\" \\\\ value\"", "a \"quoted\" \\ value")]
    [TestCase("\"100%25\"", "100%")]
    public void Should_decode_attribute_headers(string headerValue, string expected)
    {
        NativeHeaders["ce-subject"] = headerValue;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(GetHeaderIgnoringCase(actual.Headers, "ce-subject"), Is.EqualTo(expected));
    }

    [Test]
    [TestCase("%C0%A0", Description = "Overlong encoding of a space")]
    [TestCase("%E2%82", Description = "Truncated sequence")]
    [TestCase("%C3x%A4", Description = "Sequence interrupted by a literal character")]
    [TestCase("%80", Description = "Continuation byte without a lead byte")]
    [TestCase("%ED%A0%80", Description = "Encoded surrogate")]
    [TestCase("%F4%90%80%80", Description = "Code point above U+10FFFF")]
    [TestCase("%FF", Description = "Byte that never occurs in UTF-8")]
    [TestCase("100%", Description = "Trailing percent")]
    [TestCase("100%4", Description = "Percent followed by one digit")]
    [TestCase("%ZZ", Description = "Percent followed by non-hex characters")]
    [TestCase("%+1", Description = "Percent followed by a sign")]
    [TestCase("\"100%\"", Description = "Malformed percent inside a quoted string")]
    public void Should_throw_and_record_invalid_message_metric_when_an_attribute_header_is_not_valid(string headerValue)
    {
        NativeHeaders["ce-subject"] = headerValue;

        var exception = Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());

        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();
        Assert.Multiple(() =>
        {
            Assert.That(AttemptCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
            Assert.That(exception!.Message, Does.Contain("CE-SUBJECT"));
            Assert.That(exception.InnerException, Is.InstanceOf<FormatException>());
            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.HTTP_BINARY));
        });
    }

    [Test]
    [TestCase("ce-id")]
    [TestCase("ce-source")]
    [TestCase("ce-type")]
    public void Should_throw_when_a_required_attribute_is_not_valid_utf8(string property)
    {
        NativeHeaders[property] = "%C0%A0";

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
    }

    [Test]
    public void Should_leave_incoming_headers_unchanged_when_an_attribute_is_rejected()
    {
        var incomingHeaders = new Dictionary<string, string>
        {
            { "CE-ID", "C234" },
            { "CE-SOURCE", "/mycontext" },
            { "CE-TYPE", "com.example.someevent" },
            { "CE-SUBJECT", "%C0%A0" }
        };
        var bodyWriter = new ArrayBufferWriter<byte>();

        Assert.Throws<NotSupportedException>(() => EnvelopeHandler.UnwrapEnvelope(NativeMessageId, incomingHeaders, Body.Span, new ContextBag(), bodyWriter));

        Assert.Multiple(() =>
        {
            Assert.That(incomingHeaders["CE-SUBJECT"], Is.EqualTo("%C0%A0"));
            Assert.That(bodyWriter.WrittenCount, Is.Zero);
        });
    }

    [Test]
    public void Should_return_null_without_decoding_when_a_required_attribute_is_missing()
    {
        NativeHeaders.Remove("ce-type");
        NativeHeaders["ce-subject"] = "%C0%A0";

        Assert.That(RunEnvelopHandlerTest(), Is.Null);
    }

    [Test]
    public void Should_not_decode_headers_without_the_attribute_prefix()
    {
        NativeHeaders["Content-Type"] = "application/json; name=\"a%20b\"";
        NativeHeaders["subject"] = "my%20file";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/json; name=\"a%20b\""));
            Assert.That(actual.Headers["subject"], Is.EqualTo("my%20file"));
        });
    }

    static string GetHeaderIgnoringCase(Dictionary<string, string> headers, string name) =>
        headers.Single(h => string.Equals(h.Key, name, StringComparison.OrdinalIgnoreCase)).Value;

    [Test]
    public void Should_use_the_configured_attribute_instead_of_the_type_mapping()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_the_first_configured_attribute_the_message_carries()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("ce-topic", "ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase("null")]
    [TestCase(null)]
    public void Should_skip_a_configured_attribute_that_carries_no_value_and_use_the_next_one(string? value)
    {
        NativeHeaders["ce-topic"] = value;
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("ce-topic", "ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_prefer_an_earlier_configured_attribute_over_a_later_one()
    {
        NativeHeaders["ce-topic"] = "Some.Namespace.FirstType, Some.Assembly";
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.SecondType, Some.Assembly";
        UseMessageTypeAttributes("ce-topic", "ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.FirstType, Some.Assembly"));
    }

    [Test]
    public void Should_fall_back_to_the_type_mapping_when_the_configured_attribute_is_missing()
    {
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase("null")]
    [TestCase(null)]
    public void Should_fall_back_to_the_type_mapping_when_the_configured_attribute_carries_no_value(string? value)
    {
        NativeHeaders["ce-fullyqualifiedtype"] = value;
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_ignore_the_attribute_when_the_feature_is_not_configured()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_not_add_a_prefix_to_the_configured_name()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_read_a_header_that_is_not_a_CloudEvents_attribute()
    {
        NativeHeaders["x-message-type"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("x-message-type");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_the_decoded_value_of_the_configured_attribute()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.My%2BType, Some.Assembly";
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.My+Type, Some.Assembly"));
    }

    [Test]
    [TestCase("%20")]
    [TestCase("%20%20")]
    public void Should_skip_a_configured_attribute_that_decodes_to_blank_and_use_the_next_one(string value)
    {
        NativeHeaders["ce-topic"] = value;
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("ce-topic", "ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_a_decoded_assembly_qualified_name_from_the_configured_attribute()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some%2ENamespace%2EMyType,%20Some%2EAssembly";
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    void UseMessageTypeAttributes(params string[] attributes)
    {
        cloudEventsConfiguration.MessageTypeAttributes.Clear();
        cloudEventsConfiguration.MessageTypeAttributes.AddRange(attributes);
        EnvelopeHandler = new CloudEventHttpBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    (Dictionary<string, string> headers, ReadOnlyMemory<byte> body)? RunEnvelopHandlerTest()
    {
        var bodyWriter = new ArrayBufferWriter<byte>();
        var transportHeaders = NativeHeaders.ToDictionary(k => k.Key.StartsWith("ce-", StringComparison.OrdinalIgnoreCase) ? k.Key.ToUpper() : k.Key, k => k.Value);
        var headers = EnvelopeHandler.UnwrapEnvelope(NativeMessageId, transportHeaders!, Body.Span, new ContextBag(), bodyWriter);
        return headers == null ? null : (headers, bodyWriter.WrittenMemory);
    }

    void AssertTypicalFields((Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual, bool shouldHaveTime = true)
    {
        var attemptCounterSnapshot = AttemptCounter.GetMeasurementSnapshot();
        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo(NativeMessageId));
            Assert.That(actual.Headers[Headers.ReplyToAddress], Is.EqualTo(NativeHeaders["ce-source"]));
            if (shouldHaveTime)
            {
                Assert.That(actual.Headers[Headers.TimeSent], Is.EqualTo("2023-10-10 10:00:00:000000 Z"));
            }

            Assert.That(actual.Headers.ContainsKey("data"), Is.False);
            Assert.That(actual.Headers.ContainsKey("some_other_property"), Is.False);
            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));

            Assert.That(attemptCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.HTTP_BINARY));
        });
    }
}