namespace NServiceBus.Envelope.CloudEvents;

using System.Text.Json.Serialization;

sealed class CloudEventsDiagnostics
{
    public required List<EnvelopeHandlerDiagnostics> RegisteredEnvelopeHandlers { get; init; }
    public required Dictionary<string, string?[]> TypeMappings { get; init; }
}

sealed class EnvelopeHandlerDiagnostics
{
    public required string? EnvelopeHandler { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EnvelopeHandlingMode { get; init; }
}

[JsonSerializable(typeof(CloudEventsDiagnostics))]
partial class CloudEventsDiagnosticsJsonContext : JsonSerializerContext;
