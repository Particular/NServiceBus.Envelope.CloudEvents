namespace NServiceBus.AcceptanceTests.Sending;

using System.Net.Mime;
using System.Text;
using System.Text.Json;
using AcceptanceTesting;
using Amazon.SQS.Model;
using CloudNative.CloudEvents.SystemTextJson;
using EndpointTemplates;
using Envelope.CloudEvents.SQS.AcceptanceTests;
using NUnit.Framework;

// Q9 on Amazon SQS: a consumer outside NServiceBus reads the message body. The transport wraps outgoing messages in its own JSON
// unless DoNotWrapOutgoingMessages is set.
public class When_native_consumer_reads_wrapped_message : NServiceBusAcceptanceTest
{
    const string NativeQueue = "ce-native-consumer";

    [Test, CancelAfter(120_000)]
    public async Task Should_parse_with_the_CloudEvents_SDK_when_the_transport_does_not_wrap(CancellationToken cancellationToken = default)
    {
        var received = await SendAndReceiveNatively(doNotWrapOutgoingMessages: true, cancellationToken);

        var cloudEvent = new JsonEventFormatter().DecodeStructuredModeMessage(Encoding.UTF8.GetBytes(received.Body), new ContentType("application/cloudevents+json"), null);
        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(received.MessageAttributes["NServiceBus.AmazonSQS.Headers"].StringValue);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(cloudEvent.Id, Is.EqualTo("sqs-native-id"));
            Assert.That(cloudEvent.Type, Is.EqualTo(typeof(Ping).FullName));
            Assert.That(cloudEvent.Data?.ToString(), Is.EqualTo("""{"Value":"hello"}"""));
            Assert.That(headers![Headers.ContentType], Is.EqualTo("application/cloudevents+json"), "The content type travels only inside the transport's JSON headers attribute");
        }
    }

    [Test, CancelAfter(120_000)]
    public async Task Should_hide_the_CloudEvent_inside_the_transport_envelope_by_default(CancellationToken cancellationToken = default)
    {
        var received = await SendAndReceiveNatively(doNotWrapOutgoingMessages: false, cancellationToken);

        using var transportMessage = JsonDocument.Parse(received.Body);
        var innerBody = Encoding.UTF8.GetString(Convert.FromBase64String(transportMessage.RootElement.GetProperty("Body").GetString()!));

        using (Assert.EnterMultipleScope())
        {
            Assert.That(transportMessage.RootElement.TryGetProperty("specversion", out _), Is.False, "The native body is the transport's JSON, not the CloudEvent");
            Assert.That(transportMessage.RootElement.TryGetProperty("Headers", out _), Is.True);
            Assert.That(innerBody, Does.Contain("\"specversion\":\"1.0\""), "The CloudEvent is base64 inside the transport's Body property");
        }
    }

    static async Task<Message> SendAndReceiveNatively(bool doNotWrapOutgoingMessages, CancellationToken cancellationToken)
    {
        using var sqsClient = ClientFactories.CreateSqsClient();
        var queueName = TestNameHelper.GetSqsQueueName(NativeQueue, SetupFixture.NamePrefix);
        var queueUrl = (await sqsClient.CreateQueueAsync(new CreateQueueRequest { QueueName = queueName }, cancellationToken)).QueueUrl;

        _ = await Scenario.Define<Context>(c => c.DoNotWrapOutgoingMessages = doNotWrapOutgoingMessages)
            .WithEndpoint<Sender>(b => b.When(async (session, c) =>
            {
                var options = new SendOptions();
                options.SetDestination(NativeQueue);
                options.SetMessageId("sqs-native-id");
                options.WrapAsCloudEvent();
                await session.Send(new Ping { Value = "hello" }, options);
                c.Sent = true;
            }))
            .Done(c => c.Sent)
            .Run(cancellationToken);

        var response = await sqsClient.ReceiveMessageAsync(new ReceiveMessageRequest
        {
            QueueUrl = queueUrl,
            WaitTimeSeconds = 20,
            MaxNumberOfMessages = 1,
            MessageAttributeNames = ["All"]
        }, cancellationToken);

        Assert.That(response.Messages, Is.Not.Null.And.Not.Empty, "The native consumer received nothing");
        return response.Messages[0];
    }

    public class Context : ScenarioContext
    {
        public bool DoNotWrapOutgoingMessages { get; set; }
        public bool Sent { get; set; }
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() => EndpointSetup<DefaultServer>((c, r) =>
        {
            var transport = ConfigureEndpointSqsTransport.PrepareSqsTransport();
            transport.DoNotWrapOutgoingMessages = ((Context)r.ScenarioContext).DoNotWrapOutgoingMessages;
            _ = c.UseTransport(transport);
            _ = c.GetCloudEventsConfiguration().EnableSending();
        });
    }

    public class Ping : ICommand
    {
        public string Value { get; set; }
    }
}