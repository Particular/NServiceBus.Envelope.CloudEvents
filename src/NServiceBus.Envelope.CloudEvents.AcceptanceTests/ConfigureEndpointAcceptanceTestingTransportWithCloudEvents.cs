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

        // Spike only: runs the shared Core scenarios with every send and publish wrapped.
        if (Environment.GetEnvironmentVariable("CLOUDEVENTS_SPIKE_SENDING") == "wrap-all")
        {
            cloudEvents.Sending.WrapByDefault = true;
        }
        return transport.Configure(endpointName, configuration, settings, publisherMetadata);
    }
}