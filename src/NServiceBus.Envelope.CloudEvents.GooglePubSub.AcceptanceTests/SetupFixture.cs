namespace NServiceBus.AcceptanceTests;

using System.IO.Hashing;
using System.Text;
using System.Text.RegularExpressions;
using NUnit.Framework;

[SetUpFixture]
public class SetupFixture
{
    /// <summary>
    /// The Pub/Sub resource name prefix for the current run of the test suite, including the running fixture's token.
    /// </summary>
    public static string NamePrefix => runPrefix + FixtureToken();

    // Fixtures run in parallel and several reuse the same endpoint names, so each fixture needs its own name space.
    static string FixtureToken()
    {
        var className = TestContext.CurrentContext.Test.ClassName;
        return string.IsNullOrEmpty(className) ? string.Empty : (XxHash32.HashToUInt32(Encoding.UTF8.GetBytes(className)) & 0xFFFFFF).ToString("X6");
    }

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        // CI sets the prefix so its own sweep can find the resources when this process cannot clean up after itself.
        runPrefix = Environment.GetEnvironmentVariable("PUBSUB_TEST_PREFIX");

        if (string.IsNullOrEmpty(runPrefix))
        {
            runPrefix = $"AT{Regex.Replace(Convert.ToBase64String(Guid.NewGuid().ToByteArray(), 8, 8), "[/+=]", "").ToUpperInvariant()}";
        }

        TestContext.Out.WriteLine($"Name prefix: '{runPrefix}'");
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() =>
        await Cleanup.DeleteResourcesWithPrefix(runPrefix).ConfigureAwait(false);

    static string runPrefix;
}
