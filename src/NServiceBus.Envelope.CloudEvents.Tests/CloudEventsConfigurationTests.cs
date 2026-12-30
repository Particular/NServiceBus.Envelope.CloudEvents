namespace NServiceBus.Envelope.CloudEvents.Tests;

using NUnit.Framework;

[TestFixture]
public class CloudEventsConfigurationTests
{
    [Test]
    public void Should_disable_the_message_type_attributes_by_default()
    {
        var configuration = new CloudEventsConfiguration();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(configuration.MessageTypeAttributes, Is.Empty);
            Assert.That(configuration.Clone().MessageTypeAttributes, Is.Empty);
        }
    }

    [Test]
    [TestCase("")]
    [TestCase("   ")]
    public void Should_reject_a_blank_attribute_name_when_the_configuration_is_cloned(string value)
    {
        var configuration = Configure("topic", value);

        Assert.That(() => configuration.Clone(), Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_a_null_attribute_name_when_the_configuration_is_cloned()
    {
        var configuration = Configure("topic", null!);

        Assert.That(() => configuration.Clone(), Throws.ArgumentNullException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_a_duplicate_attribute_name_when_the_configuration_is_cloned()
    {
        var configuration = Configure("fullyqualifiedtype", "fullyqualifiedtype");

        Assert.That(() => configuration.Clone(), Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_reject_attribute_names_that_differ_only_in_case_when_the_configuration_is_cloned()
    {
        var configuration = Configure("fullyQualifiedType", "FULLYQUALIFIEDTYPE");

        Assert.That(() => configuration.Clone(), Throws.ArgumentException.With.Property("ParamName").EqualTo(nameof(CloudEventsConfiguration.MessageTypeAttributes)));
    }

    [Test]
    public void Should_keep_the_names_in_order()
    {
        Assert.That(Configure("topic", "fullyqualifiedtype").MessageTypeAttributes, Is.EqualTo(["topic", "fullyqualifiedtype"]));
    }

    [Test]
    public void Should_carry_the_message_type_attributes_through_clone()
    {
        var configuration = Configure("topic", "fullyqualifiedtype");

        Assert.That(configuration.Clone().MessageTypeAttributes, Is.EqualTo(["topic", "fullyqualifiedtype"]));
    }

    [Test]
    public void Should_not_share_the_list_with_the_clone()
    {
        var configuration = Configure("topic");
        var clone = configuration.Clone();

        configuration.MessageTypeAttributes.Add("fullyqualifiedtype");

        Assert.That(clone.MessageTypeAttributes, Is.EqualTo(["topic"]));
    }

    static CloudEventsConfiguration Configure(params string[] names)
    {
        var configuration = new CloudEventsConfiguration();
        configuration.MessageTypeAttributes.AddRange(names);
        return configuration;
    }
}
