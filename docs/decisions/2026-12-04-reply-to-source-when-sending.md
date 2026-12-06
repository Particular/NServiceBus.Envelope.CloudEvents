# Reply to the CloudEvent `source` when sending is supported

## Context

The package receives CloudEvents and does not send them ([Support receiving CloudEvents only](2025-10-08-support-receiving-only.md)). All three envelope handlers set `NServiceBus.ReplyToAddress` from the CloudEvent [`source`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#source-1), which [#22](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/22) added. Replying to a message that arrived as a CloudEvent is not a supported scenario. [How receiving works](../receiving.md#replies) describes what happens when a handler replies.

The two values have different meanings:

- `NServiceBus.ReplyToAddress` is the address that `Reply` and `ReplyToOriginator` send to. Core uses the header value as the destination without a routing lookup, and sagas store it as `Originator`. The [headers documentation](https://docs.particular.net/nservicebus/messaging/headers#messaging-interaction-headers-nservicebus-replytoaddress) describes it as the reply queue address.
- `source` "identifies the context in which an event happened". It is a required URI reference whose syntax and meaning the producer defines. The specification has no reply address, and its [AMQP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3-amqp-message-mapping) and [HTTP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3-http-message-mapping) bindings leave request and response patterns to the application.

The producers in the documentation samples do not put a destination in `source`. Event Grid sets it to an Azure resource path such as `/subscriptions/{id}/resourceGroups/{group}/providers/Microsoft.Storage/storageAccounts/{account}`. The [CloudEvents S3 adapter](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/adapters/aws-s3.md) sets it to `aws:s3.{region}.{bucket}`. Dapr pub/sub, which is not in the samples, sets it to the publishing application ID.

CloudEvents does not limit messages to events. A system that uses CloudEvents for all communication can use commands and request and response, so its users would expect `Reply` and `ReplyToOriginator` to work. The scenarios analyzed for the first release include `Reply` and `ReplyToOriginator` in the format of the incoming CloudEvent, but do not say which destination such a reply goes to.

## Decision

When sending is designed, it supports `Reply` and `ReplyToOriginator` for messages that arrived as CloudEvents, and the reply address comes from `source`. A producer that wants replies either puts a destination in `source`, such as the name of its queue, or the replying endpoint configures a mapping from `source` values to destinations. Replies have to handle `source` values that are not destinations.

Until then, the handlers keep mapping `source` to `NServiceBus.ReplyToAddress`.

## Consequences

- Producers that want replies have to follow a convention for `source` that the CloudEvents specification does not define, or the replying endpoint has to configure every `source` it replies to. The sending design has to document both.
- A reply mapping adds configuration next to the outgoing format configuration that the sending requirements describe.
- On Azure Service Bus, the transport copies the native `ReplyTo` property to `NServiceBus.ReplyToAddress`, and the handlers replace it with `source`. A producer that sets `ReplyTo` on purpose loses that value. This is accepted until the sending design decides which value wins.
- Until sending is designed, a reply to a message that arrived as a CloudEvent still goes to the `source` value, which is not supported. The documentation tells users not to rely on it.

## Alternative approaches

- Stop mapping `source` to the reply address. This avoids replies to values that are not destinations and keeps the native `ReplyTo` on Azure Service Bus. It was rejected because it changes the behavior of existing endpoints in a minor version, and the reply design uses `source`.
- Use the native reply property of the transport when it is present, and `source` otherwise. This respects a producer that sets a reply address on purpose. It was not chosen because only some transports have such a property and the CloudEvents bindings do not map it. The sending design should evaluate it.
- Read the reply address from an extension attribute that the producer sets. No standard attribute exists, so each integration needs its own agreement with the producer. A configurable attribute name could be one form of the reply mapping.
- Never support replies for CloudEvents, with responses sent or published to a configured destination instead. This was proposed in [#178](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/178) because the specification has no reply address and the NServiceBus guidance discourages replying to events. It was rejected because CloudEvents does not limit message semantics, and systems that use it for all communication would lose `Reply` and `ReplyToOriginator`, and would need explicit routing for every response.
