# Skip regular NServiceBus messages in permissive mode

Amended on 2026-12-25 in [#199](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/199) to also require `data` or `data_base64`. The first version rejected that requirement on the assumption that a CloudEvent without data was handled. It was acknowledged without a handler running, as the context below describes ([#210](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/210)).

## Context

Permissive JSON structured mode exists for CloudEvents producers that cannot set a `Content-Type` of `application/cloudevents+json`. It recognizes a CloudEvent from the body alone: any JSON object with a `type` property, compared case-insensitively, with numeric values accepted.

A regular NServiceBus message serialized with `System.Text.Json` is also a JSON object. A message contract with a top-level `Type` property therefore matches on the body alone. `Type` is a common property name, and an enum `Type` serializes as a number, which permissive mode accepts.

Once the handler claimed such a message, it overwrote `NServiceBus.EnclosedMessageTypes` with the `Type` value and `NServiceBus.MessageId` with any top-level `Id`, and wrote the body from `data` or `data_base64`. When neither was present the body came out empty. Core skips deserialization for an empty body, so the message was acknowledged with no handler running and nothing logged above Debug. With the outbox enabled, the top-level `Id` became the deduplication key, so a different message that reused it was dropped as a duplicate. [#183](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/183) reports both.

The endpoint that enables permissive mode receives both kinds of traffic on the same receive path: external CloudEvents, its own `SendLocal` messages, saga timeouts, and delayed retries. Permissive mode cannot require `Content-Type`, because producers that cannot set it are the reason the mode exists, so the signal that separates the two kinds of traffic has to come from somewhere else.

## Decision

In permissive mode, the JSON structured handler returns `null` when the incoming transport headers contain `NServiceBus.MessageIntent`, before it parses the body. NServiceBus documents this header as the signal for messages that NServiceBus sent ([NServiceBus: recognizing messages that NServiceBus sent](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#recognizing-messages-that-nservicebus-sent)). Returning `null` lets Core try the next handler and, when none claims the message, process it as it arrived.

Permissive mode also requires a `data` member or a non-null `data_base64` member, as strict mode requires one of them, and returns `null` when neither is present. Without data the handler would write an empty body, which Core skips. The requirement alone does not separate the two kinds of traffic, because a regular message with a top-level `Data` property still matches, so the `NServiceBus.MessageIntent` check stays.

The `NServiceBus.MessageIntent` check applies only to permissive mode. Strict mode keeps its `Content-Type` gate, which names the format explicitly.

## Consequences

- Regular NServiceBus messages reach their handlers with permissive mode enabled, the same as with it disabled.
- A CloudEvents producer that copies an `NServiceBus.MessageIntent` header onto its events is no longer unwrapped. Accepted: no CloudEvents binding puts NServiceBus headers on an event, and a producer that does is already sending NServiceBus messages.
- The `nservicebus.envelope.cloud_events.received.unwrapping_attempt` counter no longer counts regular NServiceBus messages in permissive mode, because the handler rejects them before parsing. A dashboard that reads the counter as messages received sees a drop. Accepted; the counter counts CloudEvent unwrap attempts.
- A CloudEvent without data is not unwrapped in permissive mode. Core processes it as it arrived, which normally moves it to the error queue because the envelope does not deserialize as a message. A JSON message from another producer that has a `type` property but no data is processed as if permissive mode were off.
- The check is a replaceable predicate, `CloudEventJsonStructuredEnvelopeUnwrapper.ShouldUnwrapInPermissiveMode`, whose default is the `NServiceBus.MessageIntent` check, so an endpoint that needs a different signal configures one instead of giving up permissive mode. [How receiving works](../receiving.md#how-each-handler-recognizes-a-cloudevent) documents the predicate.

## Alternative approaches

- Check `NServiceBus.EnclosedMessageTypes` instead. Rejected because transports map that header from native message properties: RabbitMQ maps it from the AMQP `type` property and Amazon SQS from `MessageTypeFullName`. A native CloudEvents producer that sets `type` on RabbitMQ therefore carries the header and would be wrongly skipped.
- Check `NServiceBus.Version` instead. Rejected because Core adds it to delayed retries and error queue copies, so a CloudEvent carries it after its first retry and is never unwrapped again ([NServiceBus: recognizing messages that NServiceBus sent](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md#recognizing-messages-that-nservicebus-sent)).
- Put the binary handlers before the JSON structured handler so header-based recognition runs first. Rejected because a structured CloudEvent may also carry `ce-` headers ([HTTP binding §3.2.3](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md#323-metadata-headers)), and with binary first the binary handler claims it and the whole envelope becomes the body. This changes strict mode, the default.
- Require `id` and `source` in permissive mode. This makes false matches rarer, but producers that omit either stop being unwrapped, which breaks users the mode was built for.
