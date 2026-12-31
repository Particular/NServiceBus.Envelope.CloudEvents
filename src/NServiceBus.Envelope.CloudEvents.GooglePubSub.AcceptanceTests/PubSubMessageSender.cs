namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Customization;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;

static class PubSubMessageSender
{
    // A queue is a topic plus a subscription with the same ID, so publishing to the endpoint's queue topic reaches its receiver.
    public static async Task PublishToQueueAsync<TEndpoint>(IDictionary<string, string> attributes, string body)
    {
        var topicId = SetupFixture.NamePrefix + Conventions.EndpointNamingConvention(typeof(TEndpoint));
        var message = new PubsubMessage { Data = ByteString.CopyFromUtf8(body) };

        foreach (var attribute in attributes)
        {
            message.Attributes[attribute.Key] = attribute.Value;
        }

        var topicName = TopicName.FromProjectTopic(ConfigureEndpointGooglePubSubTransport.ProjectId, topicId);

        await PubSubClients.Publisher.PublishAsync(topicName, [message]).ConfigureAwait(false);
    }
}
