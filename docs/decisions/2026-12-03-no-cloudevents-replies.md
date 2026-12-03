# Do not support replies in the CloudEvents format

## Context

The package unwraps incoming CloudEvents but cannot send them. [#45](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/45) lists the sending capabilities to investigate. Two of them are replies: `context.Reply` in the format of the incoming message, and `ReplyToOriginator` in sagas in the format of the message that started the saga. An internal investigation into sending was consulted for this record.

A reply needs an address to send to. CloudEvents does not define one:

- The [CloudEvents 1.0.2 specification](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) has no reply attribute. The draft on `main` and its [documented extensions](https://github.com/cloudevents/spec/tree/main/cloudevents/extensions) have none either.
- [`source`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#source-1) identifies the context in which an event happened. Its syntax and meaning are defined by the producer. It is not a queue or topic address.
- The [AMQP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3-amqp-message-mapping) and [HTTP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3-http-message-mapping) bindings leave request and response interaction patterns to the application.

CloudEvents is a specification for describing event data, and the NServiceBus documentation says that [an endpoint handling an event shouldn't use `Reply`](https://docs.particular.net/nservicebus/messaging/reply-to-a-message), because the publisher might not expect a reply. Core does not enforce that guidance: it checks only that the reply itself is not a command or an event ([`Validations.cs`](https://github.com/Particular/NServiceBus/blob/9d2895c853967fdfdf98c8785baae32769c3860f/src/NServiceBus.Core/Routing/MessagingBestPractices/Validations.cs#L26-L37)).

Other CloudEvents implementations reviewed for this decision:

- Knative Eventing returns [derived reply events](https://github.com/knative/specs/blob/0877c81be07ddad26188cfedb4b9dad5064c1b28/specs/eventing/data-plane.md#derived-reply-events) to the broker, which routes them like any other event. Its `v1alpha1` [`RequestReply`](https://github.com/knative/eventing/blob/5e5475c3492797613e232f28168f6396911f2af4/pkg/apis/eventing/v1alpha1/requestreply_types.go#L68-L79) resource correlates a reply with a request through configurable extension attributes. Neither uses an address carried in the event.
- Wolverine's [CloudEvents mapper](https://github.com/JasperFx/wolverine/blob/1734ba0555ffb271797ab26110c9e9596f40733a/src/Wolverine/Runtime/Interop/CloudEventsMapper.cs#L234-L236) reads `source` into `Envelope.Source` and maps no reply address.
- Dapr pub/sub subscribers return a [processing status](https://github.com/dapr/docs/blob/v1.19/daprdocs/content/en/developing-applications/building-blocks/pubsub/pubsub-overview.md), not a reply.

The current receive behavior is relevant. All three envelope handlers set `NServiceBus.ReplyToAddress` from `source` ([JSON structured](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/blob/c37ee01c3a531b9517b2f196e82ee8895f1eff98/src/NServiceBus.Envelope.CloudEvents/CloudEventJsonStructuredEnvelopeHandler.cs#L211-L218), [HTTP binary](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/blob/c37ee01c3a531b9517b2f196e82ee8895f1eff98/src/NServiceBus.Envelope.CloudEvents/CloudEventHttpBinaryEnvelopeHandler.cs#L55), [AMQP binary](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/blob/c37ee01c3a531b9517b2f196e82ee8895f1eff98/src/NServiceBus.Envelope.CloudEvents/CloudEventAmqpBinaryEnvelopeHandler.cs#L55)). On Azure Service Bus this overwrites the address that the transport copies from the native `ReplyTo` property ([`ServiceBusReceivedMessageExtensions.cs`](https://github.com/Particular/NServiceBus.Transport.AzureServiceBus/blob/3319956784fa3752734c84cc65d008f25ac212c9/src/Transport/Receiving/ServiceBusReceivedMessageExtensions.cs#L36-L38)). Sagas store the same value as `Originator` ([`SagaPersistenceBehavior.cs`](https://github.com/Particular/NServiceBus/blob/9d2895c853967fdfdf98c8785baae32769c3860f/src/NServiceBus.Core/Sagas/SagaPersistenceBehavior.cs#L263-L268)). As a result, `Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent send an NServiceBus-format message to a destination named after `source`.

## Decision

CloudEvents sending does not support replies. The package does not wrap replies in a CloudEvents envelope, does not infer a reply address from a CloudEvent, and does not store the incoming envelope format in saga state for `ReplyToOriginator`.

Sending CloudEvents covers `Send` and `Publish`. An endpoint that answers a CloudEvents producer sends or publishes a CloudEvent to a destination that it configures.

## Consequences

- An integration that expects a CloudEvent reply to its request cannot use `Reply` or `ReplyToOriginator`. Mitigation: the handler sends or publishes the response to an explicit destination. Correlation between the request and the response can use `NServiceBus.CorrelationId` and `NServiceBus.RelatedTo`. Mapping these headers to the draft [`correlationid` and `causationid`](https://github.com/cloudevents/spec/blob/a43f83658ee82e2c6b16382c04c55317c96e5e61/cloudevents/extensions/correlation.md) extension attributes is evaluated as part of the sending design. That extension is not part of a released specification.
- Saga data does not change. No persister changes are needed, and removing the package leaves no envelope metadata in stored sagas.
- The current receive behavior remains: `Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent are sent to a destination named after `source`. This decision does not change that behavior. It is accepted until a separate issue decides whether the handlers stop mapping `source` to `NServiceBus.ReplyToAddress` or whether such a reply fails with a clear error.
- The scope of [#45](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/45) narrows to sending and publishing.
- The sending design does not depend on this decision. If a customer scenario requires replies, support can be added later through one of the alternatives below without changing how `Send` and `Publish` wrap messages.

## Alternative approaches

- Reply in the incoming envelope format. The envelope handler records the format of each incoming message, and an opt-in interface on saga data stores it for `ReplyToOriginator`. This works without Core changes, but it still needs a reply address, which CloudEvents does not provide. It also adds saga storage for a request and response pattern that none of the reviewed implementations supports through a reply address.
- Use the native reply property of the transport, such as the Azure Service Bus and AMQP `ReplyTo` property, as the reply address. The CloudEvents bindings do not map this property, and not every transport has one. This is the most likely path if a reply scenario appears, because it uses an address that the producer sets on purpose. It requires the handlers to keep the native value instead of replacing it with `source`.
- Read the reply address from a producer-defined extension attribute, with a configurable attribute name. No standard attribute exists, so each integration needs its own agreement with the producer. This can be added later as configuration.
- Follow the Knative model: correlate the response through extension attributes and route it like any other event. This is not a reply in the NServiceBus sense. It is covered by `Send` and `Publish` with correlation attributes, which this decision keeps in scope.
