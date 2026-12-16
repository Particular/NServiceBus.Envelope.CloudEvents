namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Customization;
using Amazon.SQS.Model;
using Envelope.CloudEvents.SQS.AcceptanceTests;

// Sends the way a producer outside NServiceBus does: the body and string message attributes only.
static class NativeSqsMessage
{
    public static async Task Send<TEndpoint>(Dictionary<string, string> attributes, string body)
    {
        using var sqsClient = ClientFactories.CreateSqsClient();
        var queueUrl = await sqsClient.GetQueueUrlAsync(new GetQueueUrlRequest
        {
            QueueName = TestNameHelper.GetSqsQueueName(Conventions.EndpointNamingConvention(typeof(TEndpoint)), SetupFixture.NamePrefix)
        }).ConfigureAwait(false);

        await sqsClient.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = queueUrl.QueueUrl,
            MessageBody = body,
            MessageAttributes = attributes.ToDictionary(
                attribute => attribute.Key,
                attribute => new MessageAttributeValue { StringValue = attribute.Value, DataType = "String" })
        }).ConfigureAwait(false);
    }
}