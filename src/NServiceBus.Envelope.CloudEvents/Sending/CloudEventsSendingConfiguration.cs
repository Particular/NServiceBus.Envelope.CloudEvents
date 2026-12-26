namespace NServiceBus.Envelope.CloudEvents;

using System.Collections.Frozen;

/// <summary>
/// Spike only, not a supported API. Configures which outgoing messages are sent as JSON structured CloudEvents.
/// </summary>
public class CloudEventsSendingConfiguration
{
    internal CloudEventsSendingConfiguration()
    {
    }

    CloudEventsSendingConfiguration(CloudEventsSendingConfiguration source, CloudEventsConfiguration receiving)
    {
        WrapByDefault = source.WrapByDefault;
        Source = source.Source;
        frozenMessageTypeRules = source.messageTypeRules.ToFrozenDictionary(StringComparer.Ordinal);
        frozenDestinationRules = source.destinationRules.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

        // An incoming mapping from one CloudEvent type to exactly one .NET type is reversed, so that a round trip keeps the type.
        var reverse = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (cloudEventType, types) in receiving.TypeMappings)
        {
            if (types.Length == 1 && types[0].FullName is { } fullName)
            {
                _ = reverse.TryAdd(fullName, cloudEventType);
            }
        }

        foreach (var (type, cloudEventType) in source.outgoingTypes)
        {
            reverse[type] = cloudEventType;
        }

        frozenOutgoingTypes = reverse.ToFrozenDictionary(StringComparer.Ordinal);
    }

    /// <summary>
    /// Wraps every send and publish that no rule or option decides. Does not apply to replies.
    /// </summary>
    public bool WrapByDefault { get; set; }

    /// <summary>
    /// The CloudEvent <c>source</c>. Defaults to the endpoint's local transport address, which the receiving handlers map to
    /// <c>NServiceBus.ReplyToAddress</c>.
    /// </summary>
    public string? Source { get; set; }

    /// <summary>
    /// Wraps, or does not wrap, sends and publishes of the message type and the types derived from it.
    /// </summary>
    public void WrapMessageType(Type messageType, bool wrap = true)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        messageTypeRules[messageType.FullName!] = wrap;
    }

    /// <summary>
    /// Wraps, or does not wrap, sends to the transport address. Does not apply to publishes or replies.
    /// </summary>
    public void WrapDestination(string transportAddress, bool wrap = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transportAddress);
        destinationRules[transportAddress] = wrap;
    }

    /// <summary>
    /// Sets the CloudEvent <c>type</c> written for the message type. Without a mapping, the type comes from a
    /// <see cref="CloudEventsConfiguration.TypeMappings"/> entry that maps to this type alone, then from the type's full name.
    /// </summary>
    public void MapOutgoingType(Type messageType, string cloudEventType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentException.ThrowIfNullOrWhiteSpace(cloudEventType);
        outgoingTypes[messageType.FullName!] = cloudEventType;
    }

    internal CloudEventsSendingConfiguration Freeze(CloudEventsConfiguration receiving) => new(this, receiving);

    internal bool? MessageTypeRule(string enclosedMessageTypes)
    {
        if (frozenMessageTypeRules.Count == 0)
        {
            return null;
        }

        // Core writes the most derived type first, so the first match is the most specific rule.
        foreach (var range in enclosedMessageTypes.AsSpan().Split(';'))
        {
            var fullName = TypeFullName(enclosedMessageTypes.AsSpan()[range]);
            if (frozenMessageTypeRules.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(fullName, out var wrap))
            {
                return wrap;
            }
        }

        return null;
    }

    internal bool? DestinationRule(string transportAddress) =>
        frozenDestinationRules.TryGetValue(transportAddress, out var wrap) ? wrap : null;

    internal bool HasDestinationRules => frozenDestinationRules.Count > 0;

    internal string CloudEventType(string enclosedMessageTypes)
    {
        var span = enclosedMessageTypes.AsSpan();
        var separator = span.IndexOf(';');
        var fullName = TypeFullName(separator >= 0 ? span[..separator] : span);
        return frozenOutgoingTypes.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(fullName, out var mapped) ? mapped : fullName.ToString();
    }

    static ReadOnlySpan<char> TypeFullName(ReadOnlySpan<char> assemblyQualifiedName)
    {
        var comma = assemblyQualifiedName.IndexOf(',');
        return (comma >= 0 ? assemblyQualifiedName[..comma] : assemblyQualifiedName).Trim();
    }

    readonly Dictionary<string, bool> messageTypeRules = new(StringComparer.Ordinal);
    readonly Dictionary<string, bool> destinationRules = new(StringComparer.OrdinalIgnoreCase);
    readonly Dictionary<string, string> outgoingTypes = new(StringComparer.Ordinal);
    readonly FrozenDictionary<string, bool> frozenMessageTypeRules = FrozenDictionary<string, bool>.Empty;
    readonly FrozenDictionary<string, bool> frozenDestinationRules = FrozenDictionary<string, bool>.Empty;
    readonly FrozenDictionary<string, string> frozenOutgoingTypes = FrozenDictionary<string, string>.Empty;
}