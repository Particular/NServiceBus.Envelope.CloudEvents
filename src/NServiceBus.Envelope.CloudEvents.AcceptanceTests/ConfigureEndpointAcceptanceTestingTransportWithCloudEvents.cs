namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Support;

public class ConfigureEndpointAcceptanceTestingTransportWithCloudEvents(
    bool useNativePubSub,
    bool useNativeDelayedDelivery,
    TransportTransactionMode? transactionMode = null,
    bool? enforcePublisherMetadata = null)
    : IConfigureEndpointTestExecution
{
    readonly ConfigureEndpointAcceptanceTestingTransport transport = new(useNativePubSub, useNativeDelayedDelivery, transactionMode, enforcePublisherMetadata);

    public Task Cleanup() => transport.Cleanup();

    public Task Configure(string endpointName, EndpointConfiguration configuration, RunSettings settings,
        PublisherMetadata publisherMetadata)
    {
        var cloudEvents = configuration.EnableCloudEvents();

        // Spike only: runs the shared Core scenarios with sending enabled ("enabled") or with every send and publish wrapped ("wrap-all").
        switch (Environment.GetEnvironmentVariable("CLOUDEVENTS_SPIKE_SENDING"))
        {
            case "enabled":
                _ = cloudEvents.EnableSending();
                break;
            case "wrap-all":
                cloudEvents.EnableSending().WrapByDefault = true;
                break;
            default:
                break;
        }
        return transport.Configure(endpointName, configuration, settings, publisherMetadata);
    }
}