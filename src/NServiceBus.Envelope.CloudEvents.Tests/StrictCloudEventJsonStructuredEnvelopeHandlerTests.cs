namespace NServiceBus.Envelope.CloudEvents.Tests;

using System.Buffers;
using System.Text;
using System.Text.Json;
using Extensibility;
using Fakes;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using NUnit.Framework;

[TestFixture]
class StrictCloudEventJsonStructuredEnvelopeHandlerTests
{
    internal required TestMeterFactory MeterFactory;
    internal required string TestEndpointName;
    internal required string NativeMessageId;
    internal required Dictionary<string, string> NativeHeaders;
    internal required Dictionary<string, object?> Payload;
    internal required ReadOnlyMemory<byte> Body;
    internal required CloudEventJsonStructuredEnvelopeHandler EnvelopeHandler;
    internal required MetricCollector<long> InvalidMessageCounter;
    internal required MetricCollector<long> UnexpectedVersionCounter;
    internal required MetricCollector<long> AttemptCounter;
    internal required CloudEventsConfiguration cloudEventsConfiguration;

    class MyEvent;

    class MyOtherEvent;

    [SetUp]
    public void SetUp()
    {
        NativeMessageId = Guid.NewGuid().ToString();
        Payload = new Dictionary<string, object?>
        {
            ["type"] = "com.example.someevent",
            ["source"] = "/mycontext",
            ["id"] = Guid.NewGuid().ToString(),
            ["some_other_property"] = "some_other_value",
            ["data"] = "{}",
            ["datacontenttype"] = "application/json",
            ["time"] = "2023-10-10T10:00:00Z",
            ["specversion"] = "1.0"
        };
        cloudEventsConfiguration = new CloudEventsConfiguration
        {
            TypeMappings =
            {
                { "com.example.someevent", [typeof(MyEvent)] },
            }
        };
        cloudEventsConfiguration.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
            .EnvelopeHandlingMode = JsonStructureEnvelopeHandlingMode.Strict;

        NativeHeaders = new Dictionary<string, string>
        {
            [Headers.ContentType] = "application/cloudevents+json; charset=utf8",
            [Headers.EnclosedMessageTypes] = "TypeSetByTheTransport"
        };
        Body = new ReadOnlyMemory<byte>();
        TestEndpointName = "testEndpointName";
        MeterFactory = new();

        AttemptCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.unwrapping_attempt");

        InvalidMessageCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.invalid_message");

        UnexpectedVersionCounter = new MetricCollector<long>(MeterFactory, "NServiceBus.Envelope.CloudEvents",
            "nservicebus.envelope.cloud_events.received.unexpected_version");

        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    [Test]
    public void Should_unmarshal_regular_json()
    {
        var cloudEventBody = new Dictionary<string, string>
        {
            ["property"] = "value"
        };
        Payload["datacontenttype"] = "application/json";
        Payload["data"] = cloudEventBody;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(cloudEventBody))));
        });
    }

    [Test]
    public void Should_unmarshal_regular_json_without_datacontenttype()
    {
        var cloudEventBody = new Dictionary<string, string>
        {
            ["property"] = "value"
        };
        Payload.Remove("datacontenttype");
        Payload["data"] = cloudEventBody;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(cloudEventBody))));
        });
    }

    [Test]
    public void Should_map_type_to_all_assembly_qualified_names_separated_by_semicolon()
    {
        cloudEventsConfiguration.TypeMappings["com.example.someevent"] = [typeof(MyEvent), typeof(MyOtherEvent)];
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo($"{typeof(MyEvent).AssemblyQualifiedName};{typeof(MyOtherEvent).AssemblyQualifiedName}"));
    }

    [Test]
    public void Should_pass_through_unmapped_type()
    {
        Payload["type"] = "com.example.unmapped";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("com.example.unmapped"));
    }

    [Test]
    public void Should_use_the_configured_attribute_instead_of_the_type_mapping()
    {
        Payload["fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_use_the_first_configured_attribute_the_message_carries()
    {
        Payload["fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    [TestCase("null")]
    [TestCase(null)]
    public void Should_skip_a_configured_attribute_that_carries_no_value_and_use_the_next_one(object? value)
    {
        Payload["topic"] = value;
        Payload["fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_skip_a_configured_attribute_that_is_not_a_string_and_use_the_next_one()
    {
        Payload["topic"] = new[] { "Some.Namespace.MyType" };
        Payload["fullyqualifiedtype"] = "Some.Namespace.MyType, Some.Assembly";
        UseMessageTypeAttributes("topic", "fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo("Some.Namespace.MyType, Some.Assembly"));
    }

    [Test]
    public void Should_prefer_an_earlier_configured_attribute_over_a_later_one()
    {
        Payload["topic"] = "Some.Namespace.FirstType, Some.Assembly";
        Payload["fullyqualifiedtype"] = "Some.Namespace.SecondType, Some.Assembly";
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
    public void Should_fall_back_to_the_type_mapping_when_the_configured_attribute_carries_no_value(object? value)
    {
        Payload["fullyqualifiedtype"] = value;
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_fall_back_to_the_type_mapping_when_the_configured_attribute_is_not_a_string()
    {
        Payload["fullyqualifiedtype"] = new[] { "Some.Namespace.MyType" };
        UseMessageTypeAttributes("fullyqualifiedtype");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_unmarshal_regular_xml()
    {
        Payload["datacontenttype"] = "application/xml";
        Payload["data"] = "<much wow=\"xml\"/>";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(Payload["data"]!.ToString()!)));
        });
    }

    [Test]
    [TestCase("application/json; charset=utf-8")]
    [TestCase("application/vnd.example+json; v=2")]
    [TestCase("text/json")]
    [TestCase("APPLICATION/JSON")]
    public void Should_unmarshal_json_when_datacontenttype_declares_json(string dataContentType)
    {
        var cloudEventBody = new Dictionary<string, string>
        {
            ["property"] = "value"
        };
        Payload["datacontenttype"] = dataContentType;
        Payload["data"] = cloudEventBody;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(cloudEventBody))));
        });
    }

    [Test]
    [TestCase("application/json")]
    [TestCase("application/json; charset=utf-8")]
    [TestCase("application/vnd.example+json")]
    public void Should_write_string_data_as_json_when_datacontenttype_declares_json(string dataContentType)
    {
        Payload["datacontenttype"] = dataContentType;
        Payload["data"] = "hello";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(Encoding.UTF8.GetString(actual.Body.Span), Is.EqualTo("\"hello\""));
        });
    }

    [Test]
    public void Should_keep_the_source_escaping_for_string_data_declaring_json()
    {
        Payload["datacontenttype"] = "application/json";
        Payload["data"] = "say \"hi\"";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(JsonSerializer.Deserialize<string>(actual.Body.Span), Is.EqualTo("say \"hi\""));
    }

    [Test]
    [TestCase("application/jsonx")]
    [TestCase("application/xjson")]
    public void Should_unmarshal_text_when_datacontenttype_only_resembles_json(string dataContentType)
    {
        Payload["datacontenttype"] = dataContentType;
        Payload["data"] = "{\"property\":\"value\"}";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(Payload["data"]!.ToString()!)));
        });
    }

    [Test]
    public void Should_unmarshal_base64_binary()
    {
        var rawPayload = "<much wow=\"xml\"/>";
        Payload["datacontenttype"] = "application/xml";
        Payload.Remove("data");
        Payload["data_base64"] = Convert.ToBase64String(Encoding.UTF8.GetBytes(rawPayload));

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(rawPayload)));
        });
    }

    [Test]
    [TestCase(true, "true")]
    [TestCase(false, "false")]
    public void Should_copy_a_boolean_extension_attribute(bool value, string expectedHeader)
    {
        Payload["someflag"] = value;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Headers["someflag"], Is.EqualTo(expectedHeader));
        });
    }

    [Test]
    public void Should_ignore_missing_time()
    {
        Payload.Remove("time");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_empty_time()
    {
        Payload["time"] = "";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_null_time()
    {
        Payload["time"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_ignore_string_null_time()
    {
        Payload["time"] = "null";

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        AssertTypicalFields(actual, shouldHaveTime: false);
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_without_version()
    {
        Payload.Remove("specversion");
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("missing"));
        });
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_with_null_version()
    {
        Payload["specversion"] = null;
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("missing"));
        });
    }

    [Test]
    public void Should_report_metric_when_unmarshaling_message_with_unrecognized_version()
    {
        Payload["specversion"] = "wrong";
        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        var unexpectedVersionCounterSnapshot = UnexpectedVersionCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(unexpectedVersionCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));
            Assert.That(unexpectedVersionCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.version"],
                Is.EqualTo("wrong"));
        });
    }

    [Test]
    [TestCase("type")]
    [TestCase("id")]
    [TestCase("source")]
    public void Should_throw_when_property_is_missing(string property) =>
        Assert.Throws<NotSupportedException>(() =>
        {
            Payload.Remove(property);
            RunEnvelopHandlerTest();
        });

    [Test]
    [TestCase("type")]
    [TestCase("id")]
    [TestCase("source")]
    public void Should_throw_when_property_is_null(string property)
    {
        Payload[property] = null;

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    [Test]
    public void Should_unwrap_with_an_empty_body_when_data_properties_are_missing()
    {
        Payload.Remove("data");
        Payload.Remove("data_base64");

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            AssertTypicalFields(actual);
            Assert.That(actual.Body.IsEmpty, Is.True);
            Assert.That(InvalidMessageCounter.GetMeasurementSnapshot(), Is.Empty);
        });
    }

    [Test]
    [TestCase("type")]
    [TestCase("id")]
    [TestCase("source")]
    public void Should_record_metric_when_property_is_missing(string property)
    {
        try
        {
            Payload.Remove(property);
            RunEnvelopHandlerTest();
        }
        catch
        {
            // Ignored
        }

        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));
        });
    }

    [Test]
    public void Should_not_throw_when_data_property_is_present() =>
        Assert.DoesNotThrow(() =>
        {
            Payload["data"] = "{}";
            Payload.Remove("data_base64");
            RunEnvelopHandlerTest();
        });

    [Test]
    public void Should_not_throw_when_data_base64_property_is_present() =>
        Assert.DoesNotThrow(() =>
        {
            Payload["data_base64"] = "e30=";
            Payload.Remove("data");
            RunEnvelopHandlerTest();
        });

    [Test]
    [TestCase("APPLICATION/CLOUDEVENTS+JSON; charset=utf-8")]
    [TestCase("Application/CloudEvents+Json")]
    public void Should_recognize_the_content_type_regardless_of_its_case(string contentType)
    {
        NativeHeaders[Headers.ContentType] = contentType;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    [TestCaseSource(nameof(NonStringValues))]
    public void Should_throw_when_datacontenttype_is_not_a_string(object dataContentType)
    {
        Payload["datacontenttype"] = dataContentType;
        Payload["data"] = new Dictionary<string, string> { ["property"] = "value" };

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    [Test]
    [TestCaseSource(nameof(NonStringValues))]
    public void Should_throw_when_data_is_not_a_string_and_datacontenttype_is_not_json(object data)
    {
        Payload["datacontenttype"] = "application/xml";
        Payload["data"] = data;

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    [Test]
    public void Should_treat_null_datacontenttype_as_missing()
    {
        var cloudEventBody = new Dictionary<string, string>
        {
            ["property"] = "value"
        };
        Payload["datacontenttype"] = null;
        Payload["data"] = cloudEventBody;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/json"));
            Assert.That(actual.Body.Span.SequenceEqual(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(cloudEventBody))));
        });
    }

    static readonly object[] NonStringValues =
    [
        new Dictionary<string, string> { ["property"] = "value" },
        new[] { "value" },
        1,
        true
    ];

    [Test]
    [TestCase("application/json")]
    [TestCase(null)]
    public void Should_write_a_null_json_body_when_data_is_null(string? dataContentType)
    {
        if (dataContentType == null)
        {
            Payload.Remove("datacontenttype");
        }
        else
        {
            Payload["datacontenttype"] = dataContentType;
        }
        Payload["data"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/json"));
            Assert.That(Encoding.UTF8.GetString(actual.Body.Span), Is.EqualTo("null"));
        });
    }

    [Test]
    public void Should_throw_when_data_is_null_and_datacontenttype_is_not_json()
    {
        Payload["datacontenttype"] = "application/xml";
        Payload["data"] = null;

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    [Test]
    public void Should_throw_when_data_and_data_base64_are_both_present()
    {
        Payload["data"] = new Dictionary<string, string> { ["property"] = "value" };
        Payload["data_base64"] = "e30=";

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    [Test]
    [TestCaseSource(nameof(InvalidDataBase64Values))]
    public void Should_throw_when_data_base64_is_not_a_base64_string(object dataBase64)
    {
        Payload.Remove("data");
        Payload["data_base64"] = dataBase64;

        Assert.Throws<NotSupportedException>(() => RunEnvelopHandlerTest());
        Assert.That(InvalidMessageCounter.GetMeasurementSnapshot().Count, Is.EqualTo(1));
    }

    static readonly object[] InvalidDataBase64Values =
    [
        "not base64!",
        123,
        true,
        new Dictionary<string, string> { ["property"] = "value" },
        new List<string> { "value" }
    ];

    [Test]
    public void Should_unwrap_with_an_empty_body_when_data_is_missing_and_data_base64_is_null()
    {
        Payload.Remove("data");
        Payload["data_base64"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Body.IsEmpty, Is.True);
    }

    [Test]
    public void Should_write_a_null_json_body_when_data_and_datacontenttype_are_null()
    {
        Payload["datacontenttype"] = null;
        Payload["data"] = null;

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.ContentType], Is.EqualTo("application/json"));
            Assert.That(Encoding.UTF8.GetString(actual.Body.Span), Is.EqualTo("null"));
        });
    }

    [Test]
    public void Should_return_null_for_wrong_content_type()
    {
        NativeHeaders = new Dictionary<string, string>
        {
            [Headers.ContentType] = "weird_content"
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    public void Should_default_to_the_documented_content_type_headers()
    {
        Assert.That(new CloudEventJsonStructuredEnvelopeUnwrapper().ContentTypeHeaders,
            Is.EqualTo(new List<string> { "NServiceBus.ContentType", "Content-Type", "ContentType" }));
    }

    [Test]
    public void Should_reject_a_null_content_type_header_list()
    {
        var unwrapper = new CloudEventJsonStructuredEnvelopeUnwrapper();

        Assert.Multiple(() =>
        {
            Assert.That(() => unwrapper.ContentTypeHeaders = null!, Throws.ArgumentNullException.With.Property("ParamName")
                .EqualTo(nameof(CloudEventJsonStructuredEnvelopeUnwrapper.ContentTypeHeaders)));
            Assert.That(unwrapper.ContentTypeHeaders, Is.EqualTo(new List<string> { "NServiceBus.ContentType", "Content-Type", "ContentType" }));
        });
    }

    [Test]
    [TestCase("NServiceBus.ContentType")]
    [TestCase("nservicebus.contenttype")]
    [TestCase("Content-Type")]
    [TestCase("content-type")]
    [TestCase("CONTENTTYPE")]
    public void Should_recognize_the_content_type_under_any_header_in_the_list(string headerName)
    {
        NativeHeaders = new Dictionary<string, string>
        {
            [headerName] = "application/cloudevents+json; charset=utf8"
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_return_null_when_no_header_in_the_list_carries_the_content_type()
    {
        NativeHeaders = new Dictionary<string, string>
        {
            ["X-Ce-Content-Type"] = "application/cloudevents+json; charset=utf8"
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    public void Should_recognize_the_content_type_under_a_custom_header()
    {
        UseContentTypeHeaders("X-Ce-Content-Type");

        NativeHeaders = new Dictionary<string, string>
        {
            ["X-Ce-Content-Type"] = "application/cloudevents+json; charset=utf8"
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_ignore_the_default_headers_when_the_list_is_replaced()
    {
        UseContentTypeHeaders("X-Ce-Content-Type");

        NativeHeaders = new Dictionary<string, string>
        {
            [Headers.ContentType] = "application/cloudevents+json; charset=utf8"
        };

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body)? actual = RunEnvelopHandlerTest();

        Assert.That(actual, Is.Null);
    }

    [Test]
    public void Should_recognize_both_the_defaults_and_an_added_header()
    {
        cloudEventsConfiguration.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
            .ContentTypeHeaders.Add("X-Ce-Content-Type");
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());

        foreach (var headerName in new[] { "Content-Type", "X-Ce-Content-Type" })
        {
            NativeHeaders = new Dictionary<string, string>
            {
                [headerName] = "application/cloudevents+json; charset=utf8"
            };

            (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName), $"for header {headerName}");
        }
    }

    [Test]
    public void Should_ignore_content_type_header_changes_made_after_the_endpoint_was_configured()
    {
        // The handler holds the list captured when the configuration was cloned, so later changes are not picked up.
        var unwrapper = cloudEventsConfiguration.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!;
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
        unwrapper.ContentTypeHeaders = ["X-Ce-Content-Type"];

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    void UseContentTypeHeaders(params string[] headerNames)
    {
        cloudEventsConfiguration.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
            .ContentTypeHeaders = headerNames;
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    [Test]
    public void Should_unwrap_when_the_message_intent_header_is_present()
    {
        NativeHeaders[Headers.MessageIntent] = MessageIntent.Send.ToString();

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_ignore_the_permissive_unwrap_predicate()
    {
        cloudEventsConfiguration.EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>()!
            .ShouldUnwrapInPermissiveMode = static _ => false;
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());

        (Dictionary<string, string> Headers, ReadOnlyMemory<byte> Body) actual = RunEnvelopHandlerTest()!.Value;

        Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
    }

    [Test]
    public void Should_throw_for_invalid_body()
    {
        Assert.Throws(Is.InstanceOf<JsonException>(), () =>
        {
            var bodyWriter = new ArrayBufferWriter<byte>();
            EnvelopeHandler.UnwrapEnvelope(NativeMessageId, NativeHeaders, ReadOnlySpan<byte>.Empty, new ContextBag(), bodyWriter);
        });
    }

    [Test]
    public void Should_emit_metric_for_invalid_body()
    {
        try
        {
            var bodyWriter = new ArrayBufferWriter<byte>();
            EnvelopeHandler.UnwrapEnvelope(NativeMessageId, NativeHeaders, ReadOnlySpan<byte>.Empty, new ContextBag(), bodyWriter);
        }
        catch (Exception)
        {
            // Ignored
        }

        var attemptCounterSnapshot = AttemptCounter.GetMeasurementSnapshot();
        var invalidMessageCounterSnapshot = InvalidMessageCounter.GetMeasurementSnapshot();

        Assert.Multiple(() =>
        {
            Assert.That(attemptCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));

            Assert.That(invalidMessageCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(invalidMessageCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));
        });
    }

    void UseMessageTypeAttributes(params string[] attributes)
    {
        cloudEventsConfiguration.MessageTypeAttributes.Clear();
        cloudEventsConfiguration.MessageTypeAttributes.AddRange(attributes);
        EnvelopeHandler = new CloudEventJsonStructuredEnvelopeHandler(new(MeterFactory, TestEndpointName), cloudEventsConfiguration.Clone());
    }

    (Dictionary<string, string>, ReadOnlyMemory<byte>)? RunEnvelopHandlerTest()
    {
        var payloadWithUpperCaseKeys = Payload.ToDictionary(p => p.Key.ToUpper(), p => p.Value);
        string serializedBody = JsonSerializer.Serialize(payloadWithUpperCaseKeys);
        var fullBody = new ReadOnlyMemory<byte>(Encoding.UTF8.GetBytes(serializedBody));
        var bodyWriter = new ArrayBufferWriter<byte>();
        var headers = EnvelopeHandler.UnwrapEnvelope(NativeMessageId, NativeHeaders, fullBody.Span, new ContextBag(), bodyWriter);
        return headers == null ? null : (headers, new ReadOnlyMemory<byte>(bodyWriter.WrittenSpan.ToArray()));
    }

    void AssertTypicalFields((Dictionary<string, string> Headers, ReadOnlyMemory<byte> body) actual, bool shouldHaveTime = true)
    {
        var attemptCounterSnapshot = AttemptCounter.GetMeasurementSnapshot();
        Assert.Multiple(() =>
        {
            Assert.That(actual.Headers[Headers.MessageId], Is.EqualTo(Payload["id"]));
            Assert.That(actual.Headers[Headers.ReplyToAddress], Is.EqualTo(Payload["source"]));
            if (shouldHaveTime)
            {
                Assert.That(actual.Headers[Headers.TimeSent], Is.EqualTo("2023-10-10 10:00:00:000000 Z"));
            }

            Assert.That(actual.Headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
            Assert.That(actual.Headers["id"], Is.EqualTo(Payload["id"]));
            Assert.That(actual.Headers["type"], Is.EqualTo(Payload["type"]));
            Assert.That(actual.Headers["source"], Is.EqualTo(Payload["source"]));
            Assert.That(actual.Headers["some_other_property"], Is.EqualTo(Payload["some_other_property"]));
            Assert.That(actual.Headers.ContainsKey("data"), Is.False);
            Assert.That(actual.Headers.ContainsKey("data_base64"), Is.False);
            if (Payload.ContainsKey("datacontenttype"))
            {
                Assert.That(actual.Headers["datacontenttype"], Is.EqualTo(Payload["datacontenttype"]));
            }
            else
            {
                Assert.That(actual.Headers.ContainsKey("datacontenttype"), Is.False);
            }

            Assert.That(attemptCounterSnapshot.Count, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Value, Is.EqualTo(1));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.endpoint"], Is.EqualTo(TestEndpointName));
            Assert.That(attemptCounterSnapshot[0].Tags["nservicebus.envelope.cloud_events.received.envelope_type"],
                Is.EqualTo(CloudEventsMetrics.CloudEventTypes.JSON_STRUCTURED_STRICT));
        });
    }
}