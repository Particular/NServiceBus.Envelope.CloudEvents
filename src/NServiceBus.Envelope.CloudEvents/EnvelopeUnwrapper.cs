namespace NServiceBus.Envelope.CloudEvents;

using System.Diagnostics.CodeAnalysis;
using Features;

/// <summary>
/// Base class to define envelope unwrappers.
/// </summary>
public abstract class EnvelopeUnwrapper
{
    internal abstract void RegisterUnwrapper(FeatureConfigurationContext context, Action<EnvelopeHandlerDiagnostics> unwrapperDiagnosticWriter);
    internal void RegisterUnwrapper<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(FeatureConfigurationContext context) where THandler : class, IEnvelopeHandler => context.AddEnvelopeHandler<THandler>();
}