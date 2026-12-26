namespace NServiceBus.AcceptanceTests.Sending;

using System.Net.Mime;
using AcceptanceTesting;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using CloudNative.CloudEvents.SystemTextJson;
using EndpointTemplates;
using NUnit.Framework;

// Q9 and Q8 on Azure Service Bus: a consumer outside NServiceBus reads the wrapped event from the native message.
public class When_native_consumer_reads_wrapped_message : NServiceBusAcceptanceTest
{
    const string NativeQueue = "ce-native-consumer";

    [Test, CancelAfter(120_000)]
    public async Task Should_parse_with_the_CloudEvents_SDK_and_the_Azure_SDK(CancellationToken cancellationToken = default)
    {
        var received = await SendAndReceiveNatively(customize: false, cancellationToken);

        var cloudEvent = new JsonEventFormatter().DecodeStructuredModeMessage(received.Body.ToStream(), new ContentType(received.ContentType), null);
        var azureCloudEvent = Azure.Messaging.CloudEvent.Parse(received.Body);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(received.ContentType, Is.EqualTo("application/cloudevents+json"), "The transport maps NServiceBus.ContentType to the native content type");
            Assert.That(cloudEvent.Id, Is.EqualTo("asb-native-id"));
            Assert.That(cloudEvent.Type, Is.EqualTo(typeof(Ping).FullName));
            Assert.That(cloudEvent.Data?.ToString(), Is.EqualTo("""{"Value":"hello"}"""));
            Assert.That(azureCloudEvent!.Id, Is.EqualTo("asb-native-id"));
            Assert.That(azureCloudEvent.Data!.ToString(), Is.EqualTo("""{"Value":"hello"}"""));
            Assert.That(received.ApplicationProperties.Keys.Where(k => k.StartsWith("NServiceBus.")), Is.EquivalentTo(new[] { "NServiceBus.ContentType" }));
            Assert.That(received.ReplyTo, Is.Null, "The native ReplyTo is not set because NServiceBus.ReplyToAddress is removed");
        }
    }

    [Test, CancelAfter(120_000)]
    public async Task Should_let_native_message_customization_override_the_content_type(CancellationToken cancellationToken = default)
    {
        var received = await SendAndReceiveNatively(customize: true, cancellationToken);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(received.ContentType, Is.EqualTo("application/json"), "The customization runs in the transport, after the wrapper");
            Assert.That(received.ApplicationProperties["NServiceBus.ContentType"], Is.EqualTo("application/cloudevents+json"));
            Assert.That(Azure.Messaging.CloudEvent.Parse(received.Body)!.Id, Is.EqualTo("asb-native-id"), "The body is still the CloudEvent");
        }
    }

    static async Task<ServiceBusReceivedMessage> SendAndReceiveNatively(bool customize, CancellationToken cancellationToken)
    {
        var connectionString = Environment.GetEnvironmentVariable("AzureServiceBus_ConnectionString");
        var queuePath = $"{ConfigureEndpointAzureServiceBusTransport.FixtureToken()}/{NativeQueue}";
        var administrationClient = new ServiceBusAdministrationClient(connectionString);
        if (!await administrationClient.QueueExistsAsync(queuePath, cancellationToken))
        {
            _ = await administrationClient.CreateQueueAsync(queuePath, cancellationToken);
        }

        await using var client = new ServiceBusClient(connectionString);
        await using var receiver = client.CreateReceiver(queuePath, new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });

        _ = await Scenario.Define<Context>()
            .WithEndpoint<Sender>(b => b.When(async (session, c) =>
            {
                var options = new SendOptions();
                options.SetDestination(NativeQueue);
                options.SetMessageId("asb-native-id");
                options.WrapAsCloudEvent();
                if (customize)
                {
                    options.CustomizeNativeMessage(m => m.ContentType = "application/json");
                }

                await session.Send(new Ping { Value = "hello" }, options);
                c.Sent = true;
            }))
            .Done(c => c.Sent)
            .Run(cancellationToken);

        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30), cancellationToken);
        Assert.That(received, Is.Not.Null, "The native consumer received nothing");
        return received;
    }

    public class Context : ScenarioContext
    {
        public bool Sent { get; set; }
    }

    public class Sender : EndpointConfigurationBuilder
    {
        public Sender() => EndpointSetup<DefaultServer>(c => c.GetCloudEventsConfiguration().EnableSending());
    }

    public class Ping : ICommand
    {
        public string Value { get; set; }
    }
}