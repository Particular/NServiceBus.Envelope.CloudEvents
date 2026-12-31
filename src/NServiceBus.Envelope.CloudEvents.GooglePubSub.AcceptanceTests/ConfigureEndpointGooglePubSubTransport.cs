namespace NServiceBus.AcceptanceTests;

using AcceptanceTesting.Support;
using Google.Api.Gax;

// IConfigureEndpointTestExecution members are declared by the acceptance-testing package without a CancellationToken parameter.
#pragma warning disable PS0018
public class ConfigureEndpointGooglePubSubTransport : IConfigureEndpointTestExecution
{
    public static readonly string ProjectId = Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT");

    public Task Configure(string endpointName, EndpointConfiguration configuration, RunSettings settings, PublisherMetadata publisherMetadata)
    {
        if (string.IsNullOrEmpty(ProjectId))
        {
            throw new InvalidOperationException("Environment variable GOOGLE_CLOUD_PROJECT is not set.");
        }

        var transport = new GooglePubSubTransport(new GooglePubSubTransportOptions
        {
            ProjectId = ProjectId,
            ResourceNamePrefix = SetupFixture.NamePrefix,
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        });

        configuration.UseTransport(transport);
        configuration.EnableInstallers();
        // The Pub/Sub binary unwrapper is opt-in, so it is not registered here. Fixtures that exercise it add it themselves.
        configuration.EnableCloudEvents();

        var recoverability = configuration.Recoverability();
        recoverability.Immediate(config => config.NumberOfRetries(0));
        recoverability.Delayed(config => config.NumberOfRetries(0));

        return Task.CompletedTask;
    }

    // Resources are deleted once, globally, in SetupFixture.
    public Task Cleanup() => Task.CompletedTask;
}
#pragma warning restore PS0018
