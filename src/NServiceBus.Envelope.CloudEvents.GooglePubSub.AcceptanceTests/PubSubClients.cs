namespace NServiceBus.AcceptanceTests;

using Google.Api.Gax;
using Google.Cloud.PubSub.V1;

static class PubSubClients
{
    // The GAX clients expose no disposal API and each one opens a gRPC channel, so both are built once and reused.
    // Same detection mode as the transport under test, so PUBSUB_EMULATOR_HOST redirects these clients too.
    public static PublisherServiceApiClient Publisher { get; } =
        new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();

    public static SubscriberServiceApiClient Subscriber { get; } =
        new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();
}
