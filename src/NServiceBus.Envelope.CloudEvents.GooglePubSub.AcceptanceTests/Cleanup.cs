namespace NServiceBus.AcceptanceTests;

using Google.Api.Gax.ResourceNames;
using Google.Cloud.PubSub.V1;

static class Cleanup
{
    // Deleting a topic does not delete the subscriptions that read from it, so subscriptions go first.
    public static async Task DeleteResourcesWithPrefix(string namePrefix)
    {
        var projectId = ConfigureEndpointGooglePubSubTransport.ProjectId;

        if (string.IsNullOrEmpty(projectId) || string.IsNullOrEmpty(namePrefix))
        {
            return;
        }

        var project = ProjectName.FromProject(projectId);
        var subscriberClient = PubSubClients.Subscriber;

        await foreach (var subscription in subscriberClient.ListSubscriptionsAsync(project, null, null).ConfigureAwait(false))
        {
            if (subscription.SubscriptionName.SubscriptionId.StartsWith(namePrefix, StringComparison.Ordinal))
            {
                await subscriberClient.DeleteSubscriptionAsync(subscription.SubscriptionName).ConfigureAwait(false);
            }
        }

        var publisherClient = PubSubClients.Publisher;

        await foreach (var topic in publisherClient.ListTopicsAsync(project, null, null).ConfigureAwait(false))
        {
            if (topic.TopicName.TopicId.StartsWith(namePrefix, StringComparison.Ordinal))
            {
                await publisherClient.DeleteTopicAsync(topic.TopicName).ConfigureAwait(false);
            }
        }
    }
}
