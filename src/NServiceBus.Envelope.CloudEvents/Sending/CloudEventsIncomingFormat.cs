namespace NServiceBus.Envelope.CloudEvents;

/// <summary>
/// Spike only, not a supported API. The header that the envelope handlers add when they unwrap a CloudEvent.
/// </summary>
public static class CloudEventsIncomingFormat
{
    /// <summary>
    /// The header name. Its value is <see cref="JsonStructured"/>, <see cref="HttpBinary"/>, or <see cref="AmqpBinary"/>.
    /// </summary>
    public const string HeaderName = "NServiceBus.Envelope.CloudEvents.IncomingFormat";

    /// <summary>JSON structured content mode.</summary>
    public const string JsonStructured = "json-structured";

    /// <summary>HTTP binary content mode.</summary>
    public const string HttpBinary = "http-binary";

    /// <summary>AMQP binary content mode.</summary>
    public const string AmqpBinary = "amqp-binary";
}