# Support receiving CloudEvents only

This record was written in December 2026, after the decision, from the public issues it links, the task force's internal working notes, and an internal discussion on 2026-12-04 about the sending requirements. The date is when the design was proposed for review.

## Context

The expected users run systems where NServiceBus endpoints exchange NServiceBus messages, and some messages arrive from outside as CloudEvents, for example from Azure or AWS infrastructure. Those endpoints may later need to send messages back to the producers. Systems that use CloudEvents for all communication were also considered. No customer evidence showed such systems, and none of the .NET messaging frameworks reviewed at the time let users send every message as a CloudEvent, so they were not the target.

Sending a CloudEvent involves more choices than receiving one:

- A CloudEvent has an [event format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#event-format), such as [JSON](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md), and a [protocol binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#protocol-binding) with a content mode, such as [structured or binary](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3-http-message-mapping). The usable bindings depend on the transport.
- The message type has to be encoded as the CloudEvent [`type`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#type), which needs a mapping from the .NET type hierarchy to a string.
- The payload is serialized before it is wrapped. Different destinations may need different payload serializers, and Core supports one outgoing serializer per endpoint.
- The format may differ per destination, message type, and message purpose, and users need to override it for a single operation.
- Replies are expected to use the format of the incoming message, and `ReplyToOriginator` would need the format of the message that started the saga, stored with the saga.

The task force compared three scopes for the first release. Receiving only had the lowest estimated effort. Sending every business message as a CloudEvent was estimated at about three times that effort. Letting users choose which messages to send as CloudEvents was estimated at about six times that effort. The estimates had low confidence.

The public tracking issue [NServiceBus#7159](https://github.com/Particular/NServiceBus/issues/7159#issuecomment-3612961803) explains that sending has many possible permutations and that receiving should not wait for them.

## Decision

The package receives CloudEvents and does not send them. It has no API for outgoing messages. Endpoints that receive CloudEvents send and publish regular NServiceBus messages.

Sending is deferred until there is demand for it. [#45](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/45) tracks the investigation. When sending is designed, it has to meet these requirements from the task force's scenario analysis and the later discussion:

- Every format and binding that the package receives can also be sent.
- Users configure the outgoing format at three levels: an endpoint default, the routing configuration by destination or message type, and the options of a single send, publish, or reply. Each level overrides the previous one.
- For messages sent to a queue, the destination determines the format. For events published to a topic, the publisher determines the format.
- Configuration covers the envelope, the content mode, the payload serializer, and the type encoding.
- A reply uses the envelope and serializer of the message it replies to, unless configuration overrides them.
- `Reply` and `ReplyToOriginator` are supported. [Map `source` to the reply address without supporting replies](2026-12-04-map-source-without-supporting-replies.md) describes the reply address.
- Audit and monitoring messages are not wrapped by default. Wrapping them needs ServiceControl changes and is out of scope for the first sending release.
- Messages handled by recoverability keep the format they arrived in, and ServiceControl retries resend the message unchanged.

## Consequences

- An endpoint that has to send a CloudEvent builds it outside this package, for example with a transport SDK. Users who expect sending may not try the package, and comparable frameworks support sending. This is accepted until demand for sending is clear.
- `Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent are not a supported scenario. [Map `source` to the reply address without supporting replies](2026-12-04-map-source-without-supporting-replies.md) describes the current behavior.
- The receive design could have constrained sending. To reduce that risk, unwrapping runs in Core rather than in each transport, so a wrapping step can be added in Core next to it ([Unwrap CloudEvents through Core's envelope handler seam](2025-10-08-unwrap-through-core-envelope-seam.md)).
- `ReplyToOriginator` in the incoming format needs saga state that stores the format. Not every saga persister can store additional metadata, so this requirement depends on saga persistence changes.

## Alternative approaches

- Send every business message as a CloudEvent, with replies, `ReplyToOriginator`, audit, and monitoring messages left for later. This supports systems that use CloudEvents throughout. It was rejected because endpoints that send CloudEvents could not communicate with endpoints that do not unwrap them, and because it was a larger first step than the task force wanted.
- Let users choose which messages to send as CloudEvents, by message type, destination, and operation, with per-message serializers and `Reply` support. This covers the gradual adoption the task force expected. It was rejected for the first release because it was the largest effort, needed multiple outgoing serializers in Core and new routing configuration that had not been validated with users, and could make the initial configuration overwhelming. The requirements above come from this option, so it remains the expected direction.
