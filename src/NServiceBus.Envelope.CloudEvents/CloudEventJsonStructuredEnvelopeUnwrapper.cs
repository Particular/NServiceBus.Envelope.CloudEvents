namespace NServiceBus.Envelope.CloudEvents;

using Features;

/// <summary>
/// Unwrapper for JSON Structured cloud events envelopes.
/// </summary>
public class CloudEventJsonStructuredEnvelopeUnwrapper : EnvelopeUnwrapper
{
    internal static readonly IReadOnlyList<string> DefaultContentTypeHeaders = [Headers.ContentType, "Content-Type", "ContentType"];

    internal static readonly Func<IDictionary<string, string>, bool> DefaultShouldUnwrap =
        static headers => !headers.ContainsKey(Headers.MessageIntent);

    internal override void RegisterUnwrapper(FeatureConfigurationContext context, Action<object> unwrapperDiagnosticWriter)
    {
        RegisterUnwrapper<CloudEventJsonStructuredEnvelopeHandler>(context);
        unwrapperDiagnosticWriter(new
        {
            EnvelopeHandler = typeof(CloudEventJsonStructuredEnvelopeHandler),
            EnvelopeHandlingMode = EnvelopeHandlingMode.ToString()
        });
    }

    /// <summary>
    /// Determines the envelope handling behavior. In strict mode the unwrapper expects the correct
    /// Content-Type header. In permissive mode it always tries to parse the incoming envelope.
    /// </summary>
    public JsonStructureEnvelopeHandlingMode EnvelopeHandlingMode { get; set; } = JsonStructureEnvelopeHandlingMode.Strict;

    /// <summary>
    /// The headers that strict mode inspects to recognize a JSON structured CloudEvent. A header matches when its value
    /// contains <c>application/cloudevents+json</c>. Header names are matched case-insensitively. Replace or extend the
    /// list when the content type arrives under a header name the defaults do not cover. Permissive mode does not inspect
    /// these headers. The list is read when the endpoint starts, so later changes have no effect.
    /// </summary>
    public IList<string> ContentTypeHeaders { get; set; } = [.. DefaultContentTypeHeaders];

    /// <summary>
    /// The predicate that permissive mode runs on the transport headers before it parses the body. Return <c>false</c>
    /// to leave the message to the next envelope handler. The default returns <c>false</c> when the headers contain
    /// <c>NServiceBus.MessageIntent</c>, which NServiceBus sets on messages that it sent. Replace the predicate to
    /// skip on a different signal, or return <c>true</c> always to parse every body. Strict mode does not run this
    /// predicate; it gates on <see cref="ContentTypeHeaders"/>. The predicate is read when the endpoint starts, so
    /// later changes have no effect.
    /// </summary>
    public Func<IDictionary<string, string>, bool> ShouldUnwrap { get; set; } = DefaultShouldUnwrap;
}