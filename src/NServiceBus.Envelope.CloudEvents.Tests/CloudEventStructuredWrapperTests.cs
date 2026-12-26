namespace NServiceBus.Envelope.CloudEvents.Tests;

using System.Buffers;
using System.Net.Mime;
using System.Text;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using Extensibility;
using Fakes;
using NUnit.Framework;
using Transport;

// Spike: checks the wrapper output against the CloudEvents .NET SDK and round-trips it through the package's strict handler.
[TestFixture]
class CloudEventStructuredWrapperTests
{
    const string TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    class MyEvent;

    static OutgoingMessage CreateMessage(string contentType, byte[] body) => new("message-id", new Dictionary<string, string>
    {
        [Headers.MessageId] = "message-id",
        [Headers.ContentType] = contentType,
        [Headers.EnclosedMessageTypes] = typeof(MyEvent).AssemblyQualifiedName + ";" + typeof(object).AssemblyQualifiedName,
        [Headers.TimeSent] = "2026-12-24 10:00:00:000000 Z",
        [Headers.ConversationId] = "conversation",
        [Headers.ReplyToAddress] = "sender",
        ["$.diagnostics.originating.hostid"] = "host",
        ["x-custom"] = "kept"
    }, body);

    static CloudEventsSendingConfiguration Sending(CloudEventsConfiguration receiving)
    {
        var sending = receiving.EnableSending();
        return sending.Freeze(receiving);
    }

    static void Wrap(OutgoingMessage message, CloudEventsConfiguration receiving) =>
        CloudEventStructuredWrapperBehavior.Wrap(message, "/sender", Sending(receiving).CloudEventType, TraceParent, null);

    static CloudEvent Decode(OutgoingMessage message) =>
        new JsonEventFormatter().DecodeStructuredModeMessage(message.Body.ToArray(), new ContentType(message.Headers[Headers.ContentType]), null);

    [Test]
    public void Json_payload_goes_in_data()
    {
        var message = CreateMessage("application/json", """{"Value":"hello"}"""u8.ToArray());
        Wrap(message, new CloudEventsConfiguration());

        var cloudEvent = Decode(message);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(cloudEvent.SpecVersion, Is.EqualTo(CloudEventsSpecVersion.V1_0));
            Assert.That(cloudEvent.Id, Is.EqualTo("message-id"));
            Assert.That(cloudEvent.Source, Is.EqualTo(new Uri("/sender", UriKind.RelativeOrAbsolute)));
            Assert.That(cloudEvent.Type, Is.EqualTo(typeof(MyEvent).FullName));
            Assert.That(cloudEvent.Time, Is.EqualTo(new DateTimeOffset(2026, 12, 24, 10, 0, 0, TimeSpan.Zero)));
            Assert.That(cloudEvent.DataContentType, Is.EqualTo("application/json"));
            Assert.That(cloudEvent.Data?.ToString(), Is.EqualTo("""{"Value":"hello"}"""));
            Assert.That(cloudEvent["traceparent"], Is.EqualTo(TraceParent));
        }
    }

    [Test]
    public void Xml_payload_goes_in_a_data_string()
    {
        var message = CreateMessage("text/xml", "<MyEvent />"u8.ToArray());
        Wrap(message, new CloudEventsConfiguration());

        Assert.That(Decode(message).Data, Is.EqualTo("<MyEvent />"));
    }

    [Test]
    public void Binary_payload_goes_in_data_base64()
    {
        var message = CreateMessage("application/x-protobuf", [1, 2, 3, 255]);
        Wrap(message, new CloudEventsConfiguration());

        using (Assert.EnterMultipleScope())
        {
            Assert.That(Encoding.UTF8.GetString(message.Body.Span), Does.Contain("\"data_base64\":\"AQID/w==\""));
            Assert.That(Decode(message).Data, Is.EqualTo(new byte[] { 1, 2, 3, 255 }));
        }
    }

    [Test]
    public void Removes_NServiceBus_headers_and_keeps_user_headers()
    {
        var message = CreateMessage("application/json", "{}"u8.ToArray());
        Wrap(message, new CloudEventsConfiguration());

        Assert.That(message.Headers, Is.EquivalentTo(new Dictionary<string, string>
        {
            [Headers.ContentType] = "application/cloudevents+json",
            ["x-custom"] = "kept"
        }));
    }

    [Test]
    public void Type_uses_the_reverse_of_a_single_type_mapping()
    {
        var receiving = new CloudEventsConfiguration { TypeMappings = { { "com.example.my-event", [typeof(MyEvent)] } } };
        var message = CreateMessage("application/json", "{}"u8.ToArray());
        Wrap(message, receiving);

        Assert.That(Decode(message).Type, Is.EqualTo("com.example.my-event"));
    }

    [TestCase("application/json", new byte[] { (byte)'{', (byte)'}' })]
    [TestCase("text/xml", new byte[] { (byte)'<', (byte)'a', (byte)'/', (byte)'>' })]
    [TestCase("application/x-protobuf", new byte[] { 1, 2, 3, 255 })]
    public void Round_trips_through_the_strict_handler(string contentType, byte[] body)
    {
        var receiving = new CloudEventsConfiguration { TypeMappings = { { "com.example.my-event", [typeof(MyEvent)] } } };
        var message = CreateMessage(contentType, body);
        Wrap(message, receiving);

        using var meterFactory = new TestMeterFactory();
        var handler = new CloudEventJsonStructuredEnvelopeHandler(new CloudEventsMetrics(meterFactory, "endpoint"), receiving.Clone());
        var bodyWriter = new ArrayBufferWriter<byte>();
        var headers = handler.UnwrapEnvelope("native-id", message.Headers, message.Body.Span, new ContextBag(), bodyWriter)!;

        using (Assert.EnterMultipleScope())
        {
            Assert.That(headers[Headers.MessageId], Is.EqualTo("message-id"));
            Assert.That(headers[Headers.EnclosedMessageTypes], Is.EqualTo(typeof(MyEvent).AssemblyQualifiedName));
            Assert.That(headers[Headers.ContentType], Is.EqualTo(contentType));
            Assert.That(headers[Headers.ReplyToAddress], Is.EqualTo("/sender"));
            Assert.That(headers[Headers.TimeSent], Is.EqualTo("2026-12-24 10:00:00:000000 Z"));
            Assert.That(headers["traceparent"], Is.EqualTo(TraceParent));
            Assert.That(bodyWriter.WrittenSpan.ToArray(), Is.EqualTo(body));
        }
    }
}