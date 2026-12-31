# Engineering context

## About this repository

This repository adds CloudEvents envelope support to NServiceBus. It supports receiving CloudEvents; sending is not supported.

- `src/` — implementation and tests
- `.github/workflows/` — CI pipelines

## Start here

- [Component documentation](https://docs.particular.net/nservicebus/cloudevents) — configure envelope modes and map event types
- [Repository README](../README.md) — package overview and support links
- [Contributing](https://docs.particular.net/platform/contributing) — contribution process

## Architecture and design

- [How receiving works](receiving.md) — where unwrapping runs, how each handler recognizes a CloudEvent, which headers it sets, and what audit, recoverability, and replies see

## Upstream contracts

- [CloudEvents 1.0.2 specification](https://github.com/cloudevents/spec/tree/v1.0.2/cloudevents) — the attributes, formats, and protocol bindings the handlers implement
- [Google Cloud Pub/Sub binding for CloudEvents](https://github.com/googleapis/google-cloudevents/blob/c46f4c274465def833e3929844973ae9c202a850/docs/spec/pubsub.md) — the attribute naming and canonical value rules the Pub/Sub binary handler implements
- [NServiceBus: envelope handlers](https://github.com/Particular/NServiceBus/blob/master/docs/envelope-handlers.md) — what Core guarantees to and expects from the `IEnvelopeHandler` implementations in this package
- [NServiceBus: the NServiceBus.EnclosedMessageTypes header](https://github.com/Particular/NServiceBus/blob/master/docs/enclosed-message-types.md) — the format the handlers write for mapped types and how Core resolves it
- [NServiceBus: for downstream components](https://github.com/Particular/NServiceBus/blob/master/docs/README.md#for-downstream-components) — every contract NServiceBus documents for downstream components

## Decisions and rationale

- [Architecture and design decisions](decisions/)
  - [Implement CloudEvents as Core envelope handlers without an SDK](decisions/2025-10-08-implement-cloudevents-as-envelope-handlers.md) — why each content mode is a separate envelope handler and why the package parses CloudEvents itself; [NServiceBus: unwrap envelopes in Core before the incoming pipeline](https://github.com/Particular/NServiceBus/blob/master/docs/decisions/2025-10-01-unwrap-envelopes-in-core-before-the-incoming-pipeline.md) records why unwrapping runs in Core
  - [Support receiving CloudEvents only](decisions/2025-10-08-support-receiving-only.md) — why sending is deferred, and the requirements a sending design has to meet
  - [Require a globally unique CloudEvent id](decisions/2026-12-15-require-a-globally-unique-cloudevent-id.md) — why the CloudEvent `id` alone is the message ID, and why `source` plus `id` waits for user demand
  - [Skip regular NServiceBus messages in permissive mode](decisions/2026-12-18-skip-regular-nservicebus-messages-in-permissive-mode.md) — why permissive JSON structured mode rejects a message carrying `NServiceBus.MessageIntent`

### Decisions recorded in pull requests

- Mapped types are written to `NServiceBus.EnclosedMessageTypes` in the format Core writes when it sends a message, and are registered in the message metadata registry so they resolve when Core does not load types by name — [#156](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/156); the format and resolution rules are in [NServiceBus: the NServiceBus.EnclosedMessageTypes header](https://github.com/Particular/NServiceBus/blob/master/docs/enclosed-message-types.md)

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.
