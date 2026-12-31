namespace NServiceBus.Envelope.CloudEvents.Tests;

using System.Buffers;
using System.Text;
using System.Text.Json;
using Extensibility;
using Fakes;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using NUnit.Framework;

[TestFixture]
class CloudEventPubSubBinaryEnvelopeHandlerTests
{
    internal required TestMeterFactory MeterFactory;
    internal required string TestEndpointName;
    internal required string NativeMessageId;
    internal required Dictionary<string, string?> NativeHeaders;
    internal required ReadOnlyMemory<byte> Body;
    internal required CloudEventPubSubBinaryEnvelopeHandler EnvelopeHandler;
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

        EnvelopeHandler = new CloudEventPubSubBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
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
        NativeHeaders.Remove("ce-time");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_empty_time()
    {
        NativeHeaders["ce-time"] = "";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_null_time()
    {
        NativeHeaders["ce-time"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_string_null_time()
    {
        NativeHeaders["ce-time"] = "null";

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
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY));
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
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("wrong"));
        });
    }

    [Test]
    [TestCase("ce-type")]
    [TestCase("ce-id")]
    [TestCase("ce-source")]
    public void Should_return_null_when_attribute_is_missing(string attribute)
    {
        NativeHeaders.Remove(attribute);

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    [TestCase("ce-type")]
    [TestCase("ce-id")]
    [TestCase("ce-source")]
    public void Should_record_invalid_message_metric_when_attribute_is_missing(string attribute)
    {
        NativeHeaders.Remove(attribute);
        RunEnvelopHandlerTest();

        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY));
        });
    }

    [Test]
    [TestCase("content-type")]
    [TestCase("Content-Type")]
    [TestCase("CONTENT-TYPE")]
    public void Should_map_the_content_type_attribute_to_the_nservicebus_content_type(string attributeName)
    {
        NativeHeaders[attributeName] = "application/vnd.example+json";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/vnd.example+json"));
    }

    [Test]
    public void Should_not_set_content_type_when_no_content_type_attribute_is_present()
    {
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers.ContainsKey(Headers.ContentType), Is.False);
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase(null)]
    public void Should_ignore_an_empty_content_type_attribute(string? value)
    {
        NativeHeaders["content-type"] = value;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers.ContainsKey(Headers.ContentType), Is.False);
    }

    [Test]
    public void Should_keep_content_type_parameters_and_the_original_attribute()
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
        NativeHeaders["content-type"] = "application/vnd.example+xml";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/vnd.example+xml"));
    }

    [Test]
    [TestCase("id%20%C3%A4", "id%20%C3%A4")]
    [TestCase("100%", "100%")]
    [TestCase("a+b", "a+b")]
    public void Should_carry_the_mapped_attributes_as_the_producer_sent_them(string idValue, string expected)
    {
        NativeHeaders["ce-id"] = idValue;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo(expected));
    }

    [Test]
    [TestCase("mynewfile.jpg")]
    [TestCase("my%20new%20file.jpg")]
    [TestCase("\"my new file.jpg\"")]
    [TestCase("\"a \\\"quoted\\\" \\\\ value\"")]
    [TestCase("100%")]
    [TestCase("%C0%A0")]
    public void Should_not_decode_attribute_values(string value)
    {
        NativeHeaders["ce-subject"] = value;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(GetHeaderIgnoringCase(actual.Headers, "ce-subject"), Is.EqualTo(value));
    }

    [Test]
    public void Should_record_the_undecoded_specversion_as_a_version_mismatch()
    {
        NativeHeaders["ce-specversion"] = "%31.0";

        RunEnvelopHandlerTest();

        Assert.That(UnexpectedVersionCounter.GetMeasurementSnapshot()[0].Tags["nservicebus.envelope.cloud_events.received.version"],
            Is.EqualTo("%31.0"));
    }

    [Test]
    public void Should_throw_when_the_time_is_percent_encoded()
    {
        NativeHeaders["ce-time"] = "2023-10-10T10:00:00%2B00:00";

        // The binding carries the timestamp as written, so a percent-encoded offset never becomes a parseable timestamp.
        Assert.Throws<FormatException>(() => RunEnvelopHandlerTest());
    }

    [Test]
    public void Should_not_decode_the_type_used_for_type_mapping()
    {
        NativeHeaders["ce-type"] = "com.example.some%22event%22";
        cloudEventsConfiguration.TypeMappings.Add("com.example.some\"event\"", [typeof(MyEvent)]);
        EnvelopeHandler = new CloudEventPubSubBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        // The mapping is keyed on the decoded name, which the handler never produces, so the raw type passes through.
        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("com.example.some%22event%22"));
    }

    [Test]
    public void Should_leave_incoming_headers_unchanged()
    {
        var incomingHeaders = new Dictionary<string, string>
        {
            { "CE-ID", "C234" },
            { "CE-SOURCE", "/mycontext" },
            { "CE-TYPE", "com.example.someevent" },
            { "CE-SUBJECT", "my%20file" }
        };
        var bodyWriter = new ArrayBufferWriter<byte>();

        var headers = EnvelopeHandler.UnwrapEnvelope(NativeMessageId, incomingHeaders, Body.Span, new ContextBag(), bodyWriter);

        Assert.Multiple(() =>
        {
            Assert.That(headers, Is.Not.Null);
            Assert.That(incomingHeaders["CE-SUBJECT"], Is.EqualTo("my%20file"));
            Assert.That(bodyWriter.WrittenCount, Is.EqualTo(Body.Length));
        });
    }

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
    public void Should_read_an_attribute_that_is_not_a_CloudEvents_attribute()
    {
        NativeHeaders["x-message-type"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("x-message-type");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_the_undecoded_value_of_the_configured_attribute()
    {
        NativeHeaders["ce-fullyqualifiedtype"] = "Some.Namespace.My%2BType, Some.Assembly";
        UseMessageTypeAttributes("ce-fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.My%2BType, Some.Assembly"));
    }

    void UseMessageTypeAttributes(params string[] attributes)
    {
        cloudEventsConfiguration.MessageTypeAttributes.Clear();
        cloudEventsConfiguration.MessageTypeAttributes.AddRange(attributes);
        EnvelopeHandler = new CloudEventPubSubBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    static string GetHeaderIgnoringCase(Dictionary<string, string> headers, string name) =>
        headers.Single(h => string.Equals(h.Key, name, StringComparison.OrdinalIgnoreCase)).Value;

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
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.PUBSUB_BINARY));
        });
    }
}
