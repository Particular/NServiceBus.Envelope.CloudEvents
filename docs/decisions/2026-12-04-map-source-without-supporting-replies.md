# Map `source` to the reply address without supporting replies

## Context

All three envelope handlers set `NServiceBus.ReplyToAddress` from the CloudEvent [`source`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#source-1). The mapping was added while the handlers were written for 1.0.0 ([#22](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/22)), and its rationale was not recorded. An internal discussion on 2026-12-04 established the intent: `source` identifies the producer, and a future sending feature should be able to reply to it. The task force's working notes support this. Their scenarios include `Reply` and `ReplyToOriginator` in the format of the incoming CloudEvent, and they recommended `Reply` for the first release before the scope was reduced to receiving only. The scenarios do not say which destination such a reply goes to.

The two values have different meanings:

- `NServiceBus.ReplyToAddress` is the address that `Reply` and `ReplyToOriginator` send to. Core uses the header value as the destination without a routing lookup, and sagas store it as `Originator`. The [headers documentation](https://docs.particular.net/nservicebus/messaging/headers#messaging-interaction-headers-nservicebus-replytoaddress) describes it as the reply queue address.
- [`source`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#source-1) "identifies the context in which an event happened". It is a required URI reference whose syntax and meaning the producer defines. The specification has no reply address, and its [AMQP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3-amqp-message-mapping) and [HTTP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3-http-message-mapping) bindings leave request and response patterns to the application.

The producers in the documentation samples do not put a destination in `source`. Event Grid sets it to an Azure resource path such as `/subscriptions/{id}/resourceGroups/{group}/providers/Microsoft.Storage/storageAccounts/{account}`. The [CloudEvents S3 adapter](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/adapters/aws-s3.md) sets it to `aws:s3.{region}.{bucket}`. Dapr pub/sub, which is not in the samples, sets it to the publishing application ID.

CloudEvents does not limit messages to events. A system that uses CloudEvents for all communication can use commands and request and response, so its users would expect `Reply` and `ReplyToOriginator` to work.

## Decision

The handlers keep mapping `source` to `NServiceBus.ReplyToAddress`. Replying to a message that arrived as a CloudEvent is not a supported scenario while the package supports receiving only, and the documentation says so.

When sending is designed, it supports `Reply` and `ReplyToOriginator` for messages that arrived as CloudEvents. The reply address comes from `source`. A producer that wants replies either puts a destination in `source`, such as the name of its queue, or the replying endpoint configures a mapping from `source` values to destinations. Replies have to handle `source` values that are not destinations.

## Consequences

- A `Reply` or `ReplyToOriginator` for a message that arrived as a CloudEvent sends a regular NServiceBus message to the `source` value. It reaches the producer only when `source` happens to be a destination the transport can send to. Otherwise the send fails or goes to an unrelated destination, depending on how the transport treats the value. This is accepted because replies are not supported, and the documentation tells users not to rely on it.
- On Azure Service Bus, the transport copies the native `ReplyTo` property to `NServiceBus.ReplyToAddress`, and the handlers replace it with `source`. A producer that sets `ReplyTo` on purpose loses that value. This is accepted until replies are designed; the sending design decides which value wins.
- `source` is also available to handlers without the mapping: the structured handler copies it to a `source` header, and the binary handlers keep the `ce-source` or `cloudEvents:source` header.
- Removing the mapping later would change the behavior of existing endpoints, so it belongs in a major version.

## Alternative approaches

- Stop mapping `source` to the reply address. This avoids replies to values that are not destinations and keeps the native `ReplyTo` on Azure Service Bus. It was rejected because it changes behavior in a minor version, and the expected reply design uses `source`.
- Use the native reply property of the transport when it is present, and `source` otherwise. This respects a producer that sets a reply address on purpose. It was not chosen because only some transports have such a property and the CloudEvents bindings do not map it. The sending design should evaluate it.
- Never support replies for CloudEvents, with responses sent or published to a configured destination instead. This was proposed in [#178](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/178) because the specification has no reply address and the NServiceBus guidance discourages replying to events. It was rejected because CloudEvents does not limit message semantics, and systems that use it for all communication would lose `Reply` and `ReplyToOriginator`, and would need explicit routing for every response.
