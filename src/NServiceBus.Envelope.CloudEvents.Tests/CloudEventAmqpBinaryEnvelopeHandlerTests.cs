namespace NServiceBus.Envelope.CloudEvents.Tests;

using System.Buffers;
using System.Text;
using System.Text.Json;
using Extensibility;
using Fakes;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using NUnit.Framework;

[TestFixture("cloudEvents:")]
[TestFixture("cloudEvents_")]
class CloudEventAmqpBinaryEnvelopeHandlerTests
{
    const string ExpectedSource = "/mycontext";

    internal required TestMeterFactory MeterFactory;
    internal required string TestEndpointName;
    internal required string NativeMessageId;
    internal required Dictionary<string, string?> NativeHeaders;
    internal required CloudEventsConfiguration cloudEventsConfiguration;
    internal required CloudEventAmqpBinaryEnvelopeHandler EnvelopeHandler;
    internal required MetricCollector<long> InvalidMessageCounter;
    internal required MetricCollector<long> UnexpectedVersionCounter;
    internal required MetricCollector<long> AttemptCounter;
    internal required ReadOnlyMemory<byte> Body;

    public CloudEventAmqpBinaryEnvelopeHandlerTests(string prefix) => Prefix = prefix;

    string Prefix { get; }

    class MyEvent
    {
    }

    [SetUp]
    public void SetUp()
    {
        NativeMessageId = Guid.NewGuid().ToString();
        cloudEventsConfiguration = new CloudEventsConfiguration
        {
            TypeMappings =
            {
                { "com.example.someevent", [typeof(MyEvent)]}
            }
        };
        NativeHeaders = BuildNativeHeaders();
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

        EnvelopeHandler = new CloudEventAmqpBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    Dictionary<string, string?> BuildNativeHeaders() => new()
    {
        [$"{Prefix}type"] = "com.example.someevent",
        [$"{Prefix}source"] = ExpectedSource,
        [$"{Prefix}id"] = NativeMessageId,
        [$"{Prefix}time"] = "2023-10-10T10:00:00Z",
        [$"{Prefix}specversion"] = "1.0",
        [Headers.EnclosedMessageTypes] = "TypeSetByTheTransport"
    };

    [Test]
    public void Should_unmarshal_regular_message()
    {
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual);
        Assert.That(actual.Body.Span.SequenceEqual(Body.Span));
    }

    [Test]
    public void Should_ignore_missing_time()
    {
        NativeHeaders.Remove($"{Prefix}time");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_empty_time()
    {
        NativeHeaders[$"{Prefix}time"] = "";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_null_time()
    {
        NativeHeaders[$"{Prefix}time"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_string_null_time()
    {
        NativeHeaders[$"{Prefix}time"] = "null";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_without_version()
    {
        NativeHeaders.Remove($"{Prefix}specversion");
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("missing"));
        });
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_with_unrecognized_version()
    {
        NativeHeaders[$"{Prefix}specversion"] = "wrong";
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("wrong"));
        });
    }

    [Test]
    [TestCase("type")]
    [TestCase("id")]
    [TestCase("source")]
    public void Should_return_null_when_property_is_missing(string property)
    {
        NativeHeaders.Remove($"{Prefix}{property}");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    [TestCase("type")]
    [TestCase("id")]
    [TestCase("source")]
    public void Should_record_invalid_message_metric_when_property_is_missing(string property)
    {
        NativeHeaders.Remove($"{Prefix}{property}");
        RunEnvelopHandlerTest();

        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY));
        });
    }

    [Test]
    public void Should_not_recognize_a_message_with_another_prefix()
    {
        NativeHeaders = new Dictionary<string, string?>
        {
            ["cloudevents-type"] = "com.example.someevent",
            ["cloudevents-source"] = ExpectedSource,
            ["cloudevents-id"] = NativeMessageId
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    public void Should_prefer_the_colon_prefix_when_an_attribute_is_present_under_both_prefixes()
    {
        NativeHeaders["cloudEvents_id"] = "underscore-id";
        NativeHeaders["cloudEvents_source"] = "/underscore-context";
        NativeHeaders["cloudEvents_type"] = "com.example.otherevent";
        NativeHeaders["cloudEvents:id"] = NativeMessageId;
        NativeHeaders["cloudEvents:source"] = ExpectedSource;
        NativeHeaders["cloudEvents:type"] = "com.example.someevent";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo(NativeMessageId));
            Assert.That(actual.Headers[Headers.ReplyToAddress], Is.EqualTo(ExpectedSource));
            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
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
    public void Should_use_the_configured_attribute_instead_of_the_type_mapping()
    {
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_the_first_configured_attribute_the_message_carries()
    {
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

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
        NativeHeaders[$"{Prefix}topic"] = value;
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase("null")]
    [TestCase(null)]
    public void Should_not_fall_through_to_the_later_prefix_for_an_attribute_that_carries_no_value(string? value)
    {
        NativeHeaders["cloudEvents:topic"] = value;
        NativeHeaders["cloudEvents_topic"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_prefer_an_earlier_configured_attribute_over_a_later_one()
    {
        NativeHeaders[$"{Prefix}topic"] = "Some.Namespace.FirstType, Some.Assembly";
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = "Some.Namespace.SecondType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.FirstType, Some.Assembly"));
    }

    [Test]
    public void Should_fall_back_to_the_type_mapping_when_the_configured_attribute_is_missing()
    {
        UseMessageTypeAttributes("fullyqualifiedtype");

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
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = value;
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_ignore_the_attribute_when_the_feature_is_not_configured()
    {
        NativeHeaders[$"{Prefix}fullyqualifiedtype"] = "Some.Namespace.MyType";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    void UseMessageTypeAttributes(params string[] attributes)
    {
        cloudEventsConfiguration.MessageTypeAttributes.Clear();
        cloudEventsConfiguration.MessageTypeAttributes.AddRange(attributes);
        EnvelopeHandler = new CloudEventAmqpBinaryEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    (Dictionary<string, string> headers, ReadOnlyMemory<byte> body)? RunEnvelopHandlerTest()
    {
        var bodyWriter = new ArrayBufferWriter<byte>();
        var transportHeaders = NativeHeaders.ToDictionary(k => k.Key.StartsWith("cloudEvents", StringComparison.OrdinalIgnoreCase) ? k.Key.ToUpper() : k.Key, k => k.Value);
        var headers = EnvelopeHandler.UnwrapEnvelope(NativeMessageId, transportHeaders!, Body.Span, new ContextBag(), bodyWriter);
        return headers == null ? null : (headers, bodyWriter.WrittenMemory);
    }

    void AssertTypicalFields((Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual, bool shouldHaveTime = true)
    {
        var attemptCounterSnapshot = AttemptCounter.GetMeasurementSnapshot();
        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo(NativeMessageId));
            Assert.That(actual.Headers[Headers.ReplyToAddress], Is.EqualTo(ExpectedSource));
            if (shouldHaveTime)
            {
                Assert.That(actual.Headers[Headers.TimeSent], Is.EqualTo("2023-10-10 10:00:00:000000 Z"));
            }
            else
            {
                Assert.That(actual.Headers.ContainsKey(Headers.TimeSent), Is.False);
            }

            Assert.That(actual.Headers.ContainsKey("data"), Is.False);
            Assert.That(actual.Headers.ContainsKey("some_other_property"), Is.False);
            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));

            Assert.That(attemptCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.AMQP_BINARY));
        });
    }
}
