# How receiving works

The package receives [CloudEvents][ce-spec] and does not send them. [Support receiving CloudEvents only](decisions/2025-10-08-support-receiving-only.md) records why. This page describes how an incoming CloudEvent becomes an NServiceBus message and what the rest of the endpoint sees.

## Where unwrapping runs

`EnableCloudEvents()` enables `CloudEventsFeature`, which registers one envelope handler per entry in `CloudEventsConfiguration.EnvelopeUnwrappers` through Core's `AddEnvelopeHandler<T>()`. The package adds no pipeline behaviors and needs no transport changes. [Unwrap CloudEvents through Core's envelope handler seam](decisions/2025-10-08-unwrap-through-core-envelope-seam.md) records why.

Core runs the handlers for every message received by the main and instance-specific receivers, before the incoming pipeline starts. It tries them in order. The first handler that returns headers wins. When a handler returns `null` or throws, Core logs a warning for the exception, clears the body buffer, and tries the next handler. When no handler matches, Core treats the message as a regular NServiceBus message. The contract is described in [Envelope handlers](https://docs.particular.net/nservicebus/messaging/envelope-handlers).

The default order is JSON structured, HTTP binary, AMQP binary ([`EnvelopeUnwrappers.cs`](../src/NServiceBus.Envelope.CloudEvents/EnvelopeUnwrappers.cs)). Users can remove, add, and reorder entries. `CloudEventsFeature` takes a copy of the configuration during endpoint setup, so changes made after the endpoint is created have no effect.

Satellites and the recoverability pipeline do not run envelope handlers.

## How each handler recognizes a CloudEvent

| Handler | Recognizes a message when | Invalid CloudEvent |
|---|---|---|
| [JSON structured][ce-json], strict (default) | `Content-Type` equals or contains [`application/cloudevents+json`][ce-json] | Throws when the body is not a JSON object, or when [`id`][ce-id], [`source`][ce-source], [`type`][ce-type], or both [`data` and `data_base64`][ce-json-data] are missing |
| [JSON structured][ce-json], permissive | The body parses as a JSON object with a `type` property | Returns `null`, so the next handler is tried |
| [HTTP binary][ce-http-binary] | [Headers][ce-http-headers] `ce-id`, `ce-source`, and `ce-type` are present, case insensitive | Recognition fails and the handler returns `null` |
| [AMQP binary][ce-amqp-binary] | [Headers][ce-amqp-properties] `cloudEvents:id`, `cloudEvents:source`, and `cloudEvents:type` are present, case insensitive | Recognition fails and the handler returns `null` |

A handler that has recognized a message can still throw, for example when [`time`][ce-time] is not a valid timestamp. Core then tries the next handler, as described above.

No handler requires [`specversion`][ce-specversion] to be `1.0`. A missing or different value is logged and counted in a metric.

Permissive mode parses every body. A regular NServiceBus JSON message that has a top-level `type` property can therefore be unwrapped as a CloudEvent. Strict mode avoids this by checking `Content-Type` first.

AMQP binary accepts only the `cloudEvents:` prefix, which is the [prefix in CloudEvents 1.0.2][ce-amqp-properties]. The [draft on the specification `main` branch][ce-amqp-properties-main] also allows `cloudEvents_`.

## Header mapping

All three handlers start from a copy of the transport headers and then set these NServiceBus headers:

| CloudEvents attribute | NServiceBus header | Notes |
|---|---|---|
| [`id`][ce-id] | `NServiceBus.MessageId` | |
| [`source`][ce-source] | `NServiceBus.ReplyToAddress` | Replies are not supported; see [below](#replies) |
| [`type`][ce-type] | `NServiceBus.EnclosedMessageTypes` | Mapped through `TypeMappings`; see [Type mapping](#type-mapping) |
| [`time`][ce-time] | `NServiceBus.TimeSent` | Converted to the NServiceBus wire format; skipped when missing, empty, or `null` |
| [`datacontenttype`][ce-datacontenttype] | `NServiceBus.ContentType` | Structured mode only. Defaults to `application/json` when missing, which replaces `application/cloudevents+json` |

The structured handler also copies every attribute, including [extension attributes][ce-extensions] and the attributes in the table, to a header named after the attribute in lowercase. It skips `data`, `data_base64`, and attributes whose value is `null`. Object and array values are copied as JSON text. The binary handlers keep the `ce-` and `cloudEvents:` headers as they arrived.

Core reads the message ID from the unwrapped headers. Outbox deduplication therefore uses the CloudEvent `id` alone. The CloudEvents specification makes only [`source` plus `id`][ce-source] unique, so two producers that reuse an `id` are treated as duplicates.

## Body extraction

The binary handlers pass the body through unchanged. The structured handler writes:

- the decoded [`data_base64`][ce-json-data] value, when present;
- the [`data`][ce-json-data] string as UTF-8 text, when [`datacontenttype`][ce-datacontenttype] is present and does not end with `json`;
- the raw JSON of `data` otherwise.

Core then deserializes the body with the serializer selected from `NServiceBus.ContentType`, like any other message.

## Type mapping

`TypeMappings` maps a CloudEvent [`type`][ce-type] to one or more message types, with case-insensitive keys. An unmapped `type` is passed through as is.

The handlers write the mapped types to `NServiceBus.EnclosedMessageTypes` in the format Core writes when it sends a message: assembly-qualified names separated by `;`. A message unwrapped from a CloudEvent therefore resolves the same way as a message sent by an NServiceBus endpoint. With dynamic type loading enabled, which is the default, Core loads these types by name even when nothing registered them.

With dynamic type loading disabled, or in strict registered-only mode, Core resolves only registered types. `CloudEventsFeature` therefore also registers the mapped types in the message metadata registry. [#156](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/156) records both choices.

Core writes the message type together with its base types and interfaces. The handlers write only the mapped types. Core still invokes handlers for base types and interfaces, because it finds them from the resolved type.

## What the rest of the endpoint sees

- The incoming pipeline, handlers, sagas, and the outbox see only the unwrapped message.
- Audit sends the unwrapped body and headers, including the copied CloudEvents attributes.
- Recoverability works on the message as the transport received it. Delayed retries send the original CloudEvent back to the input queue, where it is unwrapped again. The error queue receives the original CloudEvent with the fault headers added, so a retry from ServiceControl is also unwrapped again.
- Recoverability reads the message ID from the transport headers. A CloudEvent has no `NServiceBus.MessageId` header, so recoverability uses the native message ID while the pipeline uses the CloudEvent `id`. [#155](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/155) describes the effect on tests.

## Replies

`Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent send a regular NServiceBus message to the destination in `NServiceBus.ReplyToAddress`, which holds `source`. This is not a supported scenario. The reply reaches the producer only when `source` contains a destination that the transport can send to, and the CloudEvents specification [does not require that][ce-source]. On Azure Service Bus, the mapping also replaces the address that the transport reads from the native `ReplyTo` property. [Map `source` to the reply address without supporting replies](decisions/2026-12-04-map-source-without-supporting-replies.md) records the decision and the expected direction for sending.

## Metrics and logs

The package records three counters, tagged with the endpoint name and the envelope type ([`CloudEventsMetrics.cs`](../src/NServiceBus.Envelope.CloudEvents/CloudEventsMetrics.cs)):

- `nservicebus.envelope.cloud_events.received.unwrapping_attempt`
- `nservicebus.envelope.cloud_events.received.invalid_message`
- `nservicebus.envelope.cloud_events.received.unexpected_version`

Core records its own envelope unwrapping metric for every handler invocation. The [CloudEvents documentation](https://docs.particular.net/nservicebus/cloudevents#metrics-and-logging) lists which signals each handler emits.

[ce-spec]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md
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
[ce-http-headers]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3131-http-header-names
[ce-amqp-binary]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#31-binary-content-mode
[ce-amqp-properties]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
[ce-amqp-properties-main]: https://github.com/cloudevents/spec/blob/4e83ab338a0ac6df750b3575e87ff7b12b8a6dc2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
