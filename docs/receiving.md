# How receiving works

## Where unwrapping runs

`EnableCloudEvents()` enables `CloudEventsFeature`, which registers one envelope handler per entry in `CloudEventsConfiguration.EnvelopeUnwrappers` through Core's `AddEnvelopeHandler<T>()`. [Implement CloudEvents as Core envelope handlers without an SDK](decisions/2025-10-08-implement-cloudevents-as-envelope-handlers.md) records why.

Core tries the handlers in order before the incoming pipeline starts, and the first handler that returns headers wins. When none matches, the message is processed as a regular NServiceBus message. [Envelope handlers](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md) describes the contract, including which receivers unwrap and how long the unwrapped body stays valid.

The default order is JSON structured, HTTP binary, AMQP binary ([`EnvelopeUnwrappers.cs`](../src/NServiceBus.Envelope.CloudEvents/EnvelopeUnwrappers.cs)). Users can remove, add, and reorder entries. The Pub/Sub binary unwrapper is not in the default list; add it with `EnvelopeUnwrappers.Add(new CloudEventPubSubBinaryEnvelopeUnwrapper())`. Without it, the HTTP binary handler still matches a Pub/Sub binary CloudEvent: the Google Pub/Sub transport maps message attributes to headers under their own names, so `ce-id` looks like an HTTP binary header. That handler percent-decodes the values, which the Pub/Sub binding does not call for. `CloudEventsFeature` takes a copy of the configuration during endpoint setup, so changes made after the endpoint is created have no effect.

## How each handler recognizes a CloudEvent

| Handler | Recognizes a message when | Invalid CloudEvent |
|---|---|---|
| [JSON structured][ce-json], strict (default) | Any header in the configured content type header list contains `application/cloudevents+json`. The header name and the value are matched case-insensitively. | Throws when the body is not a JSON object, when `id`, `source`, or `type` is missing or `null`, or when the data content is invalid as described below |
| JSON structured, permissive | The configured `ShouldUnwrapInPermissiveMode` predicate accepts the transport headers, and the body parses as a JSON object with a `type` property that is not `null` | Returns `null`, so the next handler is tried. This includes invalid data content as described below |
| [HTTP binary][ce-http-binary] | Headers `ce-id`, `ce-source`, and `ce-type` are present, case insensitive | Recognition fails and the handler returns `null` when a required header is missing. Throws when a `ce-` header value is not valid percent-encoded UTF-8; see [Header mapping](#header-mapping) |
| [AMQP binary][ce-amqp-binary] | `id`, `source`, and `type` are present under the `cloudEvents:` or `cloudEvents_` prefix, case insensitive | Recognition fails and the handler returns `null` |
| [Pub/Sub binary][ce-pubsub-binary] (opt-in) | Attributes `ce-id`, `ce-source`, and `ce-type` are present, case insensitive | Recognition fails and the handler returns `null` when a required attribute is missing |

The JSON structured handler treats the data content as invalid when both `data` and a non-null `data_base64` are present, when a non-null `data_base64` is not a base64 string, when `datacontenttype` is present and is not a string or `null`, or when `data` is not a string, including `null`, and `datacontenttype` does not declare JSON (see [Body extraction](#body-extraction)).

A handler that has recognized a message can still throw, for example when `time` is not a valid timestamp. Core then tries the next handler, as described above.

No handler requires [`specversion`][ce-specversion] to be `1.0`. A missing or different value is logged and counted in a metric. In the JSON structured handler, a `null` `specversion` counts as missing.

Permissive mode recognizes a CloudEvent from the body alone, so a regular NServiceBus JSON message with a top-level `type` property matches on the body. Before it parses the body, the permissive handler runs the `ShouldUnwrapInPermissiveMode` predicate over the transport headers and returns `null` when the predicate returns `false`. The default predicate returns `false` when the headers contain `NServiceBus.MessageIntent`, which [NServiceBus documents](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#recognizing-messages-that-nservicebus-sent) as the signal for messages that NServiceBus sent. [Skip regular NServiceBus messages in permissive mode](decisions/2026-12-18-skip-regular-nservicebus-messages-in-permissive-mode.md) records the decision and the alternatives. Strict mode does not run the predicate; its content type header gate names the format.

AMQP binary accepts the `cloudEvents:` prefix from [CloudEvents 1.0.2][ce-amqp-properties] and the `cloudEvents_` prefix that the [draft on the specification `main` branch][ce-amqp-properties-main] adds. Each attribute is looked up under both prefixes, so a message that mixes them is recognized. The prefixes are tried in that order, so when the same attribute is present under both, the `cloudEvents:` value wins.

Strict mode reads the content type from the headers listed in `CloudEventJsonStructuredEnvelopeUnwrapper.ContentTypeHeaders`, which defaults to `NServiceBus.ContentType`, `Content-Type`, and `ContentType`. A header matches when its name equals one in the list and its value contains `application/cloudevents+json`, both compared case-insensitively. Replace or extend the list when the content type arrives under a name the defaults do not cover. Assigning `null` throws `ArgumentNullException`. `CloudEventsFeature` copies the list into a case-insensitive set during endpoint setup, so later changes have no effect.

`CloudEventJsonStructuredEnvelopeUnwrapper.ShouldUnwrapInPermissiveMode` is the permissive predicate, a `Func<IReadOnlyDictionary<string, string>, bool>` that reads the transport headers. Assigning `null` throws `ArgumentNullException`. Replace it to skip on a different signal. The predicate gets a read-only view of the transport headers, so it cannot add or change a header. To keep the default check and add one, read the current predicate before replacing it. A predicate that returns `true` for every message makes the handler parse every body, so regular NServiceBus messages reach the CloudEvent path and the false matches the default avoids come back. `CloudEventsFeature` copies the predicate during endpoint setup, like the rest of the configuration.

## Header mapping

Every handler starts from a copy of the transport headers and then sets these NServiceBus headers:

| CloudEvents attribute | NServiceBus header | Notes |
|---|---|---|
| [`id`][ce-id] | `NServiceBus.MessageId` | |
| [`source`][ce-source] | `NServiceBus.ReplyToAddress` | Replies are not supported; see [below](#replies) |
| [`type`][ce-type] | `NServiceBus.EnclosedMessageTypes` | Mapped through `TypeMappings`, unless a configured attribute provides a usable value; see [Type mapping](#type-mapping) |
| [`time`][ce-time] | `NServiceBus.TimeSent` | Converted to the NServiceBus wire format; skipped when missing, empty, or `null` |
| [`datacontenttype`][ce-datacontenttype] | `NServiceBus.ContentType` | Structured mode reads the `datacontenttype` envelope property and defaults to `application/json` when missing, which replaces `application/cloudevents+json`. Binary modes read the protocol's content type header or attribute; see [below](#content-type-in-binary-modes) |

The structured handler also copies every attribute, including [extension attributes][ce-extensions] and the attributes in the table, to a header named after the attribute in lowercase. It skips `data`, `data_base64`, and attributes whose value is `null`. Values that are not strings, such as objects, arrays, numbers, and booleans, are copied as JSON text. The AMQP binary handler keeps the `cloudEvents:` and `cloudEvents_` headers as they arrived.

The HTTP binary handler decodes every `ce-` header value as the [HTTP binding][ce-http-header-values] requires, after it recognizes the message and before it reads any attribute. It first removes the quotes and backslash escapes of double-quoted strings, then performs one round of percent-decoding that accepts upper- and lower-case hexadecimal digits. The unwrapped headers carry the decoded values, so `ce-subject: my%20file.jpg` arrives as `my file.jpg`, and the mapped NServiceBus headers hold the decoded `id`, `source`, `type`, and `time`. Other headers, including `Content-Type`, are not decoded, because the binding encodes only attribute headers.

The binding requires a receiver to reject percent-encoded bytes that are not valid UTF-8, such as the overlong `%C0%A0`, a truncated sequence, or an encoded surrogate. The handler also rejects a `%` that is not followed by two hexadecimal digits, because a producer that follows the binding always encodes `%` as `%25`. In both cases the handler throws `NotSupportedException` that names the header, and counts the message as invalid. Core then tries the next handler, as described [above](#how-each-handler-recognizes-a-cloudevent).

The Pub/Sub binary handler applies no decoding. The [Pub/Sub binding][ce-pubsub-binary] carries each attribute value as the CloudEvents attribute type's canonical string representation, with no encoding layer to undo, so the handler reads `ce-` attribute values exactly as the transport delivered them. `my%20file.jpg` stays `my%20file.jpg`, and a value wrapped in double quotes keeps its quotes. A `TypeMappings` key and a configured `MessageTypeAttributes` value therefore have to match the value the producer wrote, not a decoded form of it. The handler throws `FormatException` when `ce-time` is not a parseable timestamp, the same way every handler does for a bad `time`.

Core reads the message ID from the unwrapped headers. Outbox deduplication therefore uses the CloudEvent `id` alone. The CloudEvents specification makes only `source` plus `id` unique, so two producers that reuse an `id` are treated as duplicates.

### Content type in binary modes

In binary content mode the data content type arrives in the protocol's content type field, which the [HTTP][ce-http-binary] and [AMQP][ce-amqp-binary] bindings take from the `Content-Type` header and the [Pub/Sub binding][ce-pubsub-binary] takes from the `content-type` message attribute. All three map it to `datacontenttype`. The binary handlers copy the field, matched case-insensitively, to `NServiceBus.ContentType`, and skip it when it is absent, empty, or only whitespace. The copied value replaces one the transport already set on `NServiceBus.ContentType`. The original header or attribute stays in the unwrapped headers as it arrived.

Core selects the serializer from `NServiceBus.ContentType`, so the copied value decides how the body is deserialized. The field name is fixed: unlike strict JSON structured mode, binary modes do not read `CloudEventJsonStructuredEnvelopeUnwrapper.ContentTypeHeaders`.

## Body extraction

The binary handlers pass the body through unchanged. The structured handler writes the body from [`data` or `data_base64`][ce-json-data]:

- the decoded `data_base64` value, when present;
- the `data` string as UTF-8 text, when `datacontenttype` is present and does not declare JSON;
- the raw JSON of `data` otherwise, which for a string value is the quoted token as the envelope carried it, and for a `null` value is `null`;
- an empty body when the event has neither `data` nor a non-null `data_base64`.

A `null` `datacontenttype` counts as missing.

[`data` is optional](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#event-data), and the [JSON event format][ce-json-data] treats a `null` `data` as an explicit `null` payload, distinct from a missing `data`. The handler unwraps both, and the two bodies keep them apart. Core deserializes an empty body only when the serializer it selects sets `IMessageSerializer.SupportsZeroLengthMessages`. Otherwise, Core skips deserialization and no handler runs for an event without data ([NServiceBus: the body buffer](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#the-body-buffer)).

As the [JSON event format][ce-json-data] defines, `datacontenttype` declares JSON when its media type, stripped of parameters, has a subtype of `json` or a subtype that ends with `+json`, for example `application/json; charset=utf-8` or `application/vnd.example+json`. The comparison ignores case, because media types are case-insensitive.

Core then deserializes the body with the serializer selected from `NServiceBus.ContentType`, like any other message.

## Type mapping

`TypeMappings` maps a CloudEvent `type` to one or more message types, with case-insensitive keys. An unmapped `type` is passed through as is.

The handlers write the mapped types to `NServiceBus.EnclosedMessageTypes` in the format Core writes when it sends a message: assembly-qualified names separated by `;`. They replace any value already in the header, such as one a transport set from a native type property. With dynamic type loading enabled, which is the default, Core loads these types by name even when nothing registered them. With dynamic type loading disabled, or in strict registered-only mode, Core resolves only registered types, so `CloudEventsFeature` also registers the mapped types. [The NServiceBus.EnclosedMessageTypes header](https://github.com/Particular/NServiceBus/blob/master/docs/enclosed-message-types.md) describes the format and how Core resolves it, and [#156](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/156) records both choices.

The handlers write only the mapped types, not their base types and interfaces. Core still invokes message handlers for base types and interfaces, because it finds them from the resolved type.

### Message type from a configured attribute

`CloudEventsConfiguration.MessageTypeAttributes` names the message attributes that carry the message type, for producers that cannot put a .NET type name in the CloudEvents `type` attribute. [#193](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/193) records the request that prompted it.

The configured attributes win over `TypeMappings`. The handlers try the names in the order given and take the first one the event carries with a value that is neither blank nor the literal `null`. In JSON structured mode, the value must also be a string; the handler skips other JSON types. A producer or transport that stringifies an absent attribute writes `null`, and the handlers treat that as not carried, as they do for `time`. That value goes to `NServiceBus.EnclosedMessageTypes` and `TypeMappings` is not consulted. When no name yields a value, the `type` attribute and `TypeMappings` decide, as they do when the setting is not configured. Recognition is unchanged: a message is taken as a CloudEvent by its content type and required attributes, not by the configured names.

The handler matches each name verbatim and adds no prefix, so the attribute does not have to be a CloudEvents attribute. Include the prefix the producer uses when you want to read one:

| Content mode | What the name is matched against |
|---|---|
| JSON structured | A top-level envelope property name |
| HTTP binary | A header name, for example `ce-fullyqualifiedtype` |
| AMQP binary | An application property name, for example `cloudEvents:fullyqualifiedtype` |
| Pub/Sub binary | A message attribute name, for example `ce-fullyqualifiedtype` |

A prefixed name reaches one binding's attributes. To read the same attribute across bindings, list each variant, for example `["ce-fullyqualifiedtype", "cloudEvents:fullyqualifiedtype"]`.

Names are matched case-insensitively. The value is written as the handler holds it, so it must name types the endpoint can resolve. In HTTP binary content mode the handler decodes `ce-` header values first; see [Header mapping](#header-mapping). The Pub/Sub binary handler holds every value undecoded. A name outside `ce-` is read as the transport carried it, because the binding encodes only attribute headers. The value uses the same format as a `TypeMappings` result: assembly-qualified names separated by `;`. It does not get the same registration. `CloudEventsFeature` registers the `TypeMappings` types in the `MessageMetadataRegistry`, which is what lets them resolve when dynamic type loading is disabled. A value from a configured attribute arrives per message and cannot be registered ahead of time, so with dynamic type loading disabled each type it names must already be registered, for example by its handlers. If no type resolves, the handlers do not fall back to `TypeMappings`. Core then uses its configured type-inference behavior; processing fails when inference is disabled or the selected deserializer cannot infer a type.

Every content mode uses the same ordered list of names. `MessageTypeAttributes` is a `List<string>` that the endpoint fills with `Add`, like `TypeMappings`. `CloudEventsFeature` copies the list during endpoint setup, so later changes have no effect. A name that is null, empty, or only whitespace throws `ArgumentException` when the endpoint starts, and so does a name that repeats an earlier one under case-insensitive matching, because the earlier entry would shadow it. The default is an empty list, which disables the lookup.

## What the rest of the endpoint sees

[Envelope handlers](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#what-the-rest-of-the-endpoint-sees) describes what audit and recoverability see of an unwrapped message. For CloudEvents this means:

- Audit sends the unwrapped body and headers, including the copied CloudEvents attributes.
- Delayed retries and the error queue carry the original CloudEvent, which is unwrapped again when it is retried.
- A CloudEvent has no `NServiceBus.MessageId` header, so recoverability uses the native message ID while the pipeline, the outbox, and audit use the CloudEvent `id`.

## Replies

`Reply` and `ReplyToOriginator` for a message that arrived as a CloudEvent send a regular NServiceBus message to the destination in `NServiceBus.ReplyToAddress`, which holds `source`. This is not a supported scenario. The reply reaches the producer only when `source` contains a destination that the transport can send to, and the CloudEvents specification does not require that. On Azure Service Bus, the mapping also replaces the address that the transport reads from the native `ReplyTo` property.

## Metrics and logs

The package records three counters, tagged with the endpoint name and the envelope type ([`CloudEventsMetrics.cs`](../src/NServiceBus.Envelope.CloudEvents/CloudEventsMetrics.cs)):

- `nservicebus.envelope.cloud_events.received.unwrapping_attempt`
- `nservicebus.envelope.cloud_events.received.invalid_message`
- `nservicebus.envelope.cloud_events.received.unexpected_version`

The permissive JSON structured handler records an unwrapping attempt only for messages it takes as CloudEvent candidates. A message the `ShouldUnwrapInPermissiveMode` predicate rejects records nothing.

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
[ce-http-header-values]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#3132-http-header-values
[ce-amqp-binary]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#31-binary-content-mode
[ce-amqp-properties]: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
[ce-amqp-properties-main]: https://github.com/cloudevents/spec/blob/4e83ab338a0ac6df750b3575e87ff7b12b8a6dc2/cloudevents/bindings/amqp-protocol-binding.md#3131-amqp-application-property-names
[ce-pubsub-binary]: https://github.com/googleapis/google-cloudevents/blob/c46f4c274465def833e3929844973ae9c202a850/docs/spec/pubsub.md#31-binary-content-mode
