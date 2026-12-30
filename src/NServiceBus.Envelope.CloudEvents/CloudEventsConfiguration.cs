namespace NServiceBus.Envelope.CloudEvents;

using System.Collections.Frozen;

/// <summary>
/// Configuration settings for CloudEvents envelope handling.
/// </summary>
public class CloudEventsConfiguration
{
    static readonly IReadOnlySet<string> DefaultContentTypeHeaders =
        CloudEventJsonStructuredEnvelopeUnwrapper.DefaultContentTypeHeaders.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    readonly FrozenDictionary<string, string> enclosedMessageTypes = FrozenDictionary<string, string>.Empty;

    /// <summary>
    /// Creates a new instance of the <see cref="CloudEventsConfiguration"/>.
    /// </summary>
    public CloudEventsConfiguration()
    {
        TypeMappings = new(StringComparer.OrdinalIgnoreCase);
        EnvelopeUnwrappers = [];
        MessageTypeAttributes = [];
    }

    // Shields the runtime from later changes to the user-provided instance, everything the handlers need is computed here.
    CloudEventsConfiguration(CloudEventsConfiguration source)
    {
        TypeMappings = new(source.TypeMappings.Select(kvp => KeyValuePair.Create(kvp.Key, (Type[])kvp.Value.Clone())), StringComparer.OrdinalIgnoreCase);
        EnvelopeUnwrappers = source.EnvelopeUnwrappers;
        MessageTypeAttributes = [.. source.MessageTypeAttributes];
        ValidateMessageTypeAttributes(MessageTypeAttributes);

        // Assembly-qualified names allow Core to load the mapped types even when they are not registered
        // in the message metadata registry, and ';' is the separator Core expects for multiple types.
        enclosedMessageTypes = TypeMappings.ToFrozenDictionary(
            kvp => kvp.Key,
            kvp => string.Join(';', kvp.Value.Select(t => t.AssemblyQualifiedName)),
            StringComparer.OrdinalIgnoreCase);
        var jsonStructured = EnvelopeUnwrappers.Find<CloudEventJsonStructuredEnvelopeUnwrapper>();
        IsStrictJsonStructuredHandling = jsonStructured?.EnvelopeHandlingMode == JsonStructureEnvelopeHandlingMode.Strict;
        ContentTypeHeaders = jsonStructured?.ContentTypeHeaders.ToFrozenSet(StringComparer.OrdinalIgnoreCase)
            ?? DefaultContentTypeHeaders;
        ShouldUnwrapInPermissiveMode = jsonStructured?.ShouldUnwrapInPermissiveMode
            ?? CloudEventJsonStructuredEnvelopeUnwrapper.DefaultShouldUnwrapInPermissiveMode;
    }

    /// <summary>
    /// Specify type mappings. Allows the user to map string values from the `type` property in incoming cloud events to a type string that NServiceBus expects.
    /// </summary>
    public Dictionary<string, Type[]> TypeMappings { get; }

    /// <summary>
    /// Names of the message attributes that carry the NServiceBus message type, for producers that cannot put the type in
    /// the CloudEvents <c>type</c> attribute. Each name is looked up as given, with no prefix added, so the attribute does
    /// not have to be a CloudEvents attribute. Add the names in the order the handlers should try them. The first one the
    /// message carries with a value that is neither blank nor the literal <c>null</c> is written to
    /// <c>NServiceBus.EnclosedMessageTypes</c> instead of the <see cref="TypeMappings"/> result. When no name yields a
    /// value, the <c>type</c> attribute and <see cref="TypeMappings"/> decide. Include the binding prefix when the producer
    /// puts the value under one, for example <c>ce-fullyqualifiedtype</c> in HTTP binary content mode and
    /// <c>cloudEvents:fullyqualifiedtype</c> in AMQP binary content mode. Names are matched case-insensitively, and the
    /// value is written as the handler holds it, so it must name a type the endpoint can resolve. In HTTP binary content
    /// mode a <c>ce-</c> header value is percent-decoded before the lookup. The names are read when the endpoint starts,
    /// so later changes have no effect. The default is an empty list, which disables the lookup.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// Thrown when the endpoint starts if a name is null, empty, or consists only of white space, or if two names name the
    /// same attribute under case-insensitive matching.
    /// </exception>
    public List<string> MessageTypeAttributes { get; }

    /// <summary>
    /// The envelope unwrappers to use to handle incoming message envelops.
    /// </summary>
    public EnvelopeUnwrappers EnvelopeUnwrappers { get; }

    internal bool IsStrictJsonStructuredHandling { get; }

    internal IReadOnlySet<string> ContentTypeHeaders { get; } = DefaultContentTypeHeaders;

    internal Func<IReadOnlyDictionary<string, string>, bool> ShouldUnwrapInPermissiveMode { get; } = CloudEventJsonStructuredEnvelopeUnwrapper.DefaultShouldUnwrapInPermissiveMode;

    internal CloudEventsConfiguration Clone() => new(this);

    // The list stays open for the user to fill in, so the names are checked where the configuration is frozen for the endpoint.
    static void ValidateMessageTypeAttributes(List<string> names)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var name in names)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name, nameof(MessageTypeAttributes));

            if (!seen.Add(name))
            {
                throw new ArgumentException(
                    $"'{name}' names the same attribute as an earlier entry. Remove the duplicate.",
                    nameof(MessageTypeAttributes));
            }
        }
    }

    // A null value means the CloudEvent carried no usable type, so the mapping decides.
    internal string GetEnclosedMessageTypes(string cloudEventType, string? messageTypeAttribute) =>
        messageTypeAttribute ?? enclosedMessageTypes.GetValueOrDefault(cloudEventType, cloudEventType);
}