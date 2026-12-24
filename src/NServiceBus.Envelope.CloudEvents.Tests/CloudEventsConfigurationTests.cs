namespace NServiceBus.Envelope.CloudEvents.Tests;

using NUnit.Framework;

[TestFixture]
public class CloudEventsConfigurationTests
{
    [Test]
    public void Should_disable_the_message_type_attributes_by_default()
    {
        Assert.That(new CloudEventsConfiguration().MessageTypeAttributes, Is.Empty);
    }

    [Test]
    public void Should_reject_a_null_array()
    {
        var configuration = new CloudEventsConfiguration();

        Assert.That(() => configuration.MessageTypeAttributes = null!, Throws.ArgumentNullException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    public void Should_reject_a_blank_attribute_name(string value)
    {
        var configuration = new CloudEventsConfiguration();

        Assert.That(() => configuration.MessageTypeAttributes = ["topic", value], Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_a_null_attribute_name()
    {
        var configuration = new CloudEventsConfiguration();

        Assert.That(() => configuration.MessageTypeAttributes = ["topic", null!], Throws.ArgumentNullException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_a_duplicate_attribute_name()
    {
        var configuration = new CloudEventsConfiguration();

        Assert.That(() => configuration.MessageTypeAttributes = ["fullyqualifiedtype", "fullyqualifiedtype"], Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_attribute_names_that_differ_only_in_case()
    {
        var configuration = new CloudEventsConfiguration();

        Assert.That(() => configuration.MessageTypeAttributes = ["fullyQualifiedType", "FULLYQUALIFIEDTYPE"], Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_keep_the_assigned_names_in_order()
    {
        var configuration = new CloudEventsConfiguration { MessageTypeAttributes = ["topic", "fullyqualifiedtype"] };

        Assert.That(configuration.MessageTypeAttributes, Is.EqualTo(["topic", "fullyqualifiedtype"]));
    }

    [Test]
    public void Should_carry_the_message_type_attributes_through_clone()
    {
        var configuration = new CloudEventsConfiguration { MessageTypeAttributes = ["topic", "fullyqualifiedtype"] };

        Assert.That(configuration.Clone().MessageTypeAttributes, Is.EqualTo(["topic", "fullyqualifiedtype"]));
    }

    [Test]
    public void Should_not_share_the_array_with_the_clone()
    {
        var names = new[] { "topic", "fullyqualifiedtype" };
        var configuration = new CloudEventsConfiguration { MessageTypeAttributes = names };

        var clone = configuration.Clone();
        names[0] = "changed";

        Assert.That(clone.MessageTypeAttributes, Is.EqualTo(["topic", "fullyqualifiedtype"]));
    }
}
