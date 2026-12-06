# Unwrap CloudEvents through Core's envelope handler seam

This record was written in December 2026, after the decision, from the pull requests and review discussions it links and from the task force's internal working notes. The date is when the design was proposed for review.

## Context

Endpoints need to handle CloudEvents that cloud infrastructure delivers to their input queue, such as Azure Blob Storage events delivered by Event Grid to Azure Service Bus, and S3 notifications delivered to Amazon SQS. The CloudEvents envelope carries the identifier ([`id`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#id)), the event type ([`type`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#type)), and the payload ([`data`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#event-data)) in a format that NServiceBus does not read.

The design had to meet these constraints:

- Endpoints that do not enable CloudEvents must not pay for it on the receive path.
- One implementation of a CloudEvents format must work on every transport that can carry it.
- Pipeline behaviors expect the message ID to be available from the start of the incoming pipeline and expect the incoming message not to be replaced while the pipeline runs.
- The feature must be removable by deprecating a package, without a breaking change to Core.

## Decision

Core exposes an envelope handler seam: the public `IEnvelopeHandler` interface and the `AddEnvelopeHandler<T>()` feature extension, introduced in [NServiceBus#7422](https://github.com/Particular/NServiceBus/pull/7422). Core runs the registered handlers after the transport hands over a message and before the incoming pipeline starts. The first handler that returns headers produces the message that enters the pipeline.

This package implements the CloudEvents [formats](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats) and [protocol bindings](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings) as envelope handlers and registers them from `CloudEventsFeature`. It parses JSON with `Utf8JsonReader` and has no dependency on a CloudEvents SDK. Transports are not changed.

[How receiving works](../receiving.md) describes the resulting behavior.

## Consequences

- Every transport that surfaces headers and a body supports the CloudEvents formats without transport changes. Transport-specific constraints stay in the transport. For example, how a native message attribute becomes a header is decided by each transport.
- Endpoints without registered handlers pay only for an empty handler loop and a buffer writer object per message. The buffer writer rents memory only when a handler writes to it. This cost is accepted.
- No pipeline behavior can run before unwrapping, so operations on the full transport payload, such as decompression, cannot happen first. This was raised in the [review of NServiceBus#7422](https://github.com/Particular/NServiceBus/pull/7422#discussion_r2676525438) and accepted; it can be revisited if a concrete need appears.
- Recoverability does not unwrap. Delayed retries and the error queue receive the CloudEvent as it arrived, and the next receive unwraps it again. Recoverability reads the native message ID while the pipeline reads the CloudEvent `id`, as described in [#155](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/155). This mismatch is accepted; #155 notes that it deserves a separate look in Core.
- Components that do not run the Core pipeline, such as the Messaging Bridge and ServiceControl, do not unwrap. They move the original message, which is accepted.
- `IEnvelopeHandler` is a public Core API and has to be maintained as one. The working notes expected the seam to ship as an experimental API, which would have been easier to remove; it shipped in NServiceBus 10.1 without an experimental marker. Its signature writes the body into an `IBufferWriter<byte>` to avoid allocations on the receive path ([NServiceBus#7585](https://github.com/Particular/NServiceBus/pull/7585)).
- Without an SDK, the package owns the parsing code and its conformance with the specification. In return, the receive path has no SDK allocations, and users take no additional dependency.

## Alternative approaches

- An envelope seam in each transport. Transports already translate native messages, and this would let unwrapping run before any Core code. It was rejected because each CloudEvents format would be implemented once per transport, as the [NServiceBus#7422 review](https://github.com/Particular/NServiceBus/pull/7422#discussion_r2675414537) records. The task force's scenario analysis also showed that a transport would need context it does not have: whether it runs in an endpoint or in ServiceControl, which queue is the error queue, whether an outgoing message is an audit message or a reply, and the format of the message that started a saga. It is the alternative most likely to return, because transports already have their own envelopes, such as the SQS transport message.
- A behavior in the transport receive stage. This needs no Core change. It was rejected because behaviors that run before it could not rely on the message ID, and the transport receive context does not allow replacing the body, so the behavior would have to recreate the context. The [NServiceBus#7422 review](https://github.com/Particular/NServiceBus/pull/7422#discussion_r2676646537) records the concern about recreating message objects.
- A translation endpoint, similar to the Messaging Bridge, that unwraps messages before forwarding them. It was rejected because it adds an endpoint to deploy and monitor, an extra hop for every message, and routing configuration for every format and destination.
- The CloudNative.CloudEvents or Azure.Messaging CloudEvents types. They were rejected to keep the dependency surface small and to avoid their allocations on the receive path.
