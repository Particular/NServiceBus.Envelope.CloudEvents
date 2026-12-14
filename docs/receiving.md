# How receiving works

## Where unwrapping runs

`EnableCloudEvents()` enables `CloudEventsFeature`, which registers one envelope handler per entry in `CloudEventsConfiguration.EnvelopeUnwrappers` through Core's `AddEnvelopeHandler<T>()`. [Implement CloudEvents as Core envelope handlers without an SDK](decisions/2025-10-08-implement-cloudevents-as-envelope-handlers.md) records why.

Core tries the handlers in order before the incoming pipeline starts, and the first handler that returns headers wins. When none matches, the message is processed as a regular NServiceBus message. [Envelope handlers](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md) describes the contract, including which receivers unwrap and how long the unwrapped body stays valid.

The default order is JSON structured, HTTP binary, AMQP binary ([`EnvelopeUnwrappers.cs`](../src/NServiceBus.Envelope.CloudEvents/EnvelopeUnwrappers.cs)). Users can remove, add, and reorder entries. `CloudEventsFeature` takes a copy of the configuration during endpoint setup, so changes made after the endpoint is created have no effect.

## How each handler recognizes a CloudEvent

| Handler | Recognizes a message when | Invalid CloudEvent |
|---|---|---|
| [JSON structured][ce-json], strict (default) | `NServiceBus.ContentType` equals or contains `application/cloudevents+json` | Throws when the body is not a JSON object, or when `id`, `source`, `type`, or both `data` and `data_base64` are missing |
| JSON structured, permissive | The body parses as a JSON object with a `type` property | Returns `null`, so the next handler is tried |
| [HTTP binary][ce-http-binary] | Headers `ce-id`, `ce-source`, and `ce-type` are present, case insensitive | Recognition fails and the handler returns `null` |
| [AMQP binary][ce-amqp-binary] | Headers `cloudEvents:id`, `cloudEvents:source`, and `cloudEvents:type` are present, case insensitive | Recognition fails and the handler returns `null` |

A handler that has recognized a message can still throw, for example when `time` is not a valid timestamp. Core then tries the next handler, as described above.

No handler requires [`specversion`][ce-specversion] to be `1.0`. A missing or different value is logged and counted in a metric.

Permissive mode is not part of the CloudEvents specification, which tells structured mode apart by the content type alone. It exists for producers that write a structured CloudEvent body without a header that marks it as one. CloudEvents defines no binding for transports without a native content type, such as Amazon SQS, so those producers have no standard place for that marker. The [Amazon SQS sample](https://docs.particular.net/samples/aws/cloud-events/) enables permissive mode for this reason, and the [transport requirements](https://docs.particular.net/nservicebus/cloudevents) on the public CloudEvents page list what each transport sets.

Permissive mode parses every body. A regular NServiceBus JSON message that has a top-level `type` property can therefore be unwrapped as a CloudEvent. The JSON structured handler runs first by default, so the same applies to a binary-mode CloudEvent whose data has a top-level `type` property: the binary handler never sees it. Strict mode avoids both by checking `NServiceBus.ContentType` first.

Strict mode reads `NServiceBus.ContentType`, not a native content type. A structured CloudEvent carries its content type in the protocol's own content-type field, such as the [HTTP `Content-Type` header][ce-http-structured-ct] or the [AMQP `content-type` property][ce-amqp-structured-ct]. Azure Service Bus and RabbitMQ copy that field into `NServiceBus.ContentType` so that Core can select the deserializer, and strict mode relies on that mapping ([Azure Service Bus](https://docs.particular.net/transports/azure-service-bus/native-integration), [RabbitMQ](https://docs.particular.net/transports/rabbitmq/native-integration)). On other transports, the producer has to set a header or message attribute named `NServiceBus.ContentType`, as described for [Amazon SQS](https://docs.particular.net/transports/sqs/native-integration) and [Google Pub/Sub](https://docs.particular.net/transports/google-pub-sub/transaction-support#message-headers). The [Google Pub/Sub binding][ce-pubsub] puts the content type in a `content-type` attribute, which the Pub/Sub transport passes on as a header with that name, so strict mode does not recognize those messages. This follows from the transport code and is not covered by a test.

The binary handlers recognize a binding by the header prefix, whatever the transport. They use the header values as they arrive: they do not percent-decode `ce-` values, which the [HTTP binding][ce-http-values] requires, and they do not set `NServiceBus.ContentType` from the content type of the message. On Azure Service Bus and RabbitMQ, the transport sets that header from the native content type; on other transports, Core deserializes the body with the main serializer unless the producer sets the header.

AMQP binary accepts only the `cloudEvents:` prefix, which is the [prefix in CloudEvents 1.0.2][ce-amqp-properties]. The [draft on the specification `main` branch][ce-amqp-properties-main] also allows `cloudEvents_`.

## Header mapping

All three handlers start from a copy of the transport headers and then set these NServiceBus headers:

| CloudEvents attribute | NServiceBus header | Notes |
|---|---|---|
| [`id`][ce-id] | `NServiceBus.MessageId` | See [message identity](https://docs.particular.net/nservicebus/messaging/message-identity) |
| [`source`][ce-source] | `NServiceBus.ReplyToAddress` | Replies are not supported; see [below](#replies) |
| [`type`][ce-type] | `NServiceBus.EnclosedMessageTypes` | Mapped through `TypeMappings`; see [Type mapping](#type-mapping) and [message type detection](https://docs.particular.net/nservicebus/messaging/message-type-detection) |
| [`time`][ce-time] | `NServiceBus.TimeSent` | Converted to the NServiceBus wire format; skipped when missing, empty, or `null` |
| [`datacontenttype`][ce-datacontenttype] | `NServiceBus.ContentType` | Structured mode only. Defaults to `application/json` when missing, which replaces `application/cloudevents+json`. Core selects the [serializer](https://docs.particular.net/nservicebus/serialization/) from this header |

The structured handler also copies every attribute, including [extension attributes][ce-extensions] and the attributes in the table, to a header named after the attribute in lowercase. It skips `data`, `data_base64`, and attributes whose value is `null`. Object and array values are copied as JSON text. The binary handlers keep the `ce-` and `cloudEvents:` headers as they arrived.

Core reads the message ID from the unwrapped headers. Outbox deduplication therefore uses the CloudEvent `id` alone. The CloudEvents specification makes only `source` plus `id` unique, so two producers that reuse an `id` are treated as duplicates.

## Body extraction

The binary handlers pass the body through unchanged. The structured handler writes the body from [`data` or `data_base64`][ce-json-data]:

- the decoded `data_base64` value, when present;
- the `data` string as UTF-8 text, when `datacontenttype` is present and does not end with `json`;
- the raw JSON of `data` otherwise.

Core then deserializes the body with the serializer selected from `NServiceBus.ContentType`, like any other message.

## Type mapping

`TypeMappings` maps a CloudEvent `type` to one or more message types, with case-insensitive keys. An unmapped `type` is passed through as is.

The handlers write the mapped types to `NServiceBus.EnclosedMessageTypes` in the format Core writes when it sends a message: assembly-qualified names separated by `;`. With dynamic type loading enabled, which is the default, Core loads these types by name even when nothing registered them. With dynamic type loading disabled, or in strict registered-only mode, Core resolves only registered types, so `CloudEventsFeature` also registers the mapped types. [The NServiceBus.EnclosedMessageTypes header](https://github.com/Particular/NServiceBus/blob/master/docs/enclosed-message-types.md) describes the format and how Core resolves it, and [#156](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/156) records both choices.

The handlers write only the mapped types, not their base types and interfaces. Core still invokes message handlers for base types and interfaces, because it finds them from the resolved type.

## What the rest of the endpoint sees

[Envelope handlers](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#what-the-rest-of-the-endpoint-sees) describes what audit and recoverability see of an unwrapped message. For CloudEvents this means:

- Audit sends the unwrapped body and headers, including the copied CloudEvents attributes.
- Delayed retries and the error queue carry the original CloudEvent, which is unwrapped again when it is retried.
- A CloudEvent has no `NServiceBus.MessageId` header, so recoverability uses the native message ID while the pipeline, the outbox, and audit use the CloudEvent `id`. [Recoverability](https://docs.particular.net/nservicebus/recoverability/) describes the retry and error queue behavior.

## Replies

`Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent send a regular NServiceBus message to the destination in `NServiceBus.ReplyToAddress`, which holds `source`. This is not a supported scenario. The reply reaches the producer only when `source` contains a destination that the transport can send to, and the CloudEvents specification does not require that. On Azure Service Bus, the mapping also replaces the address that the transport reads from the native `ReplyTo` property.

## Metrics and logs

The package records three counters, tagged with the endpoint name and the envelope type ([`CloudEventsMetrics.cs`](../src/NServiceBus.Envelope.CloudEvents/CloudEventsMetrics.cs)):

- `nservicebus.envelope.cloud_events.received.unwrapping_attempt`
- `nservicebus.envelope.cloud_events.received.invalid_message`
- `nservicebus.envelope.cloud_events.received.unexpected_version`

Core records its own envelope unwrapping metric for every handler invocation. The [CloudEvents documentation](https://docs.particular.net/nservicebus/cloudevents#metrics-and-logging) lists which signals each handler emits.

[ce-id]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#id
[ce-source]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#source-1
[ce-type]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#type
[ce-specversion]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#specversion
[ce-time]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#time
[ce-datacontenttype]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#datacontenttype
[ce-extensions]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#extension-context-attributes
[ce-json]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#3-envelope
[ce-json-data]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#31-handling-of-data
[ce-http-binary]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#31-binary-content-mode
[ce-http-values]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3132-http-header-values
[ce-http-structured-ct]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#321-http-content-type
[ce-amqp-structured-ct]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#321-amqp-content-type
[ce-pubsub]: https://github.com/googleapis/google-cloudevents/blob/main/docs/spec/pubsub.md#321-content-type
[ce-amqp-binary]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#31-binary-content-mode
[ce-amqp-properties]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
[ce-amqp-properties-main]: https://github.com/cloudevents/spec/blob/4e83ab338a0ac6df750b3575e87ff7b12b8a6dc2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
