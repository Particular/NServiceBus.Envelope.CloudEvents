# Support receiving CloudEvents only

## Context

The expected users run systems where NServiceBus endpoints exchange NServiceBus messages, and some messages arrive from outside as CloudEvents, for example from Azure or AWS infrastructure. Those endpoints may later need to send messages back to the producers. Systems that use CloudEvents for all communication were also considered. No customer evidence showed such systems, and none of the .NET messaging frameworks reviewed let users send every message as a CloudEvent, so they were not the target.

Sending a CloudEvent involves more choices than receiving one:

- A CloudEvent has an [event format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#event-format), such as [JSON](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md), and a [protocol binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#protocol-binding) with a content mode, such as [structured or binary](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3-http-message-mapping). The usable bindings depend on the transport. Each binding lets the sender choose the content mode, but the binding defines what binary mode looks like: the attribute prefix, how values are encoded, and where `datacontenttype` goes. Some protocols, such as NATS before 2.2 and MQTT 3.1.1, carry only structured mode.
- The message type has to be encoded as the CloudEvent [`type`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#type), which needs a mapping from the .NET type hierarchy to a string.
- The payload is serialized before it is wrapped. Different destinations may need different payload serializers, and Core supports one outgoing serializer per endpoint.
- The format may differ per destination, message type, and message purpose, and users need to override it for a single operation.
- Replies are expected to use the format of the incoming message, and `ReplyToOriginator` would need the format of the message that started the saga, stored with the saga.

Three scopes were considered for the first release. Receiving only had the lowest estimated effort. Sending every business message as a CloudEvent was estimated at about three times that effort. Letting users choose which messages to send as CloudEvents was estimated at about six times that effort. The estimates had low confidence.

## Decision

The package receives CloudEvents and does not send them. It has no API for outgoing messages. Endpoints that receive CloudEvents send and publish regular NServiceBus messages.

Sending is deferred until there is demand for it. When sending is designed, it has to meet these requirements:

- Every format and binding that the package receives can also be sent, on every transport that can carry the binding. Structured mode with the JSON format can be sent on every transport.
- Users configure the outgoing format at three levels: an endpoint default, the routing configuration by destination or message type, and the options of a single send, publish, or reply. Each level overrides the previous one.
- For messages sent to a queue, the destination determines the format. For events published to a topic, the publisher determines the format.
- Configuration covers the envelope, the content mode, the payload serializer, and the type encoding.
- A reply uses the envelope and serializer of the message it replies to, unless configuration overrides them.
- `Reply` and `ReplyToOriginator` are supported.
- Audit and monitoring messages are not wrapped by default. Wrapping them needs ServiceControl changes and is out of scope for the first sending release.
- Messages handled by recoverability keep the format they arrived in, and ServiceControl retries resend the message unchanged.

## Consequences

- An endpoint that has to send a CloudEvent builds it outside this package, for example with a transport SDK. Users who expect sending may not try the package, and comparable frameworks support sending. This is accepted until demand for sending is clear.
- `Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent are not a supported scenario until sending is designed.
- The receive design could constrain sending. To reduce that risk, unwrapping runs in Core rather than in each transport, so a wrapping step can be added in Core next to it ([Unwrap envelopes in Core before the incoming pipeline](https://github.com/Particular/NServiceBus/blob/master/docs/decisions/2025-10-01-unwrap-envelopes-in-core-before-the-incoming-pipeline.md)).
- `ReplyToOriginator` in the incoming format needs saga state that stores the format. Not every saga persister can store additional metadata, so this requirement depends on saga persistence changes.
- Binary mode can be sent only where the transport writes each header as separate native metadata. The Amazon SQS transport writes all headers into one message attribute or into the body, so a consumer outside NServiceBus cannot read a binary CloudEvent sent through it. Binary mode on Amazon SQS needs a transport change, and the HTTP binary mode that the package receives there from native message attributes cannot be sent back. This is accepted until sending is designed.
- Core does not tell a wrapper which binding a transport uses: `TransportDefinition` reports delayed delivery, publish/subscribe, time to be received, and transaction modes, and nothing about header mapping. A sending design has to get the binding from the transport or from configuration.

## Alternative approaches

- Send every business message as a CloudEvent, with replies, `ReplyToOriginator`, audit, and monitoring messages left for later. This supports systems that use CloudEvents throughout. It was rejected because endpoints that send CloudEvents could not communicate with endpoints that do not unwrap them, and because it increased the initial release scope beyond receiving.
- Let users choose which messages to send as CloudEvents, by message type, destination, and operation, with per-message serializers and `Reply` support. This supports gradual adoption alongside existing NServiceBus endpoints. It was rejected for the first release because it was the largest effort, needed multiple outgoing serializers in Core and new routing configuration that had not been validated with users, and could make the initial configuration overwhelming. The requirements above come from this option, so it remains the expected direction.
