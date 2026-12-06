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
- [Envelope handlers](https://docs.particular.net/nservicebus/messaging/envelope-handlers) — the `IEnvelopeHandler` contract Core calls before the incoming pipeline
- [NServiceBus: for downstream components](https://github.com/Particular/NServiceBus/blob/master/docs/README.md#for-downstream-components) — every contract NServiceBus documents for transports, persisters, and serializers

## Decisions and rationale

- [Architecture and design decisions](decisions/)
  - [Unwrap CloudEvents through Core's envelope handler seam](decisions/2025-10-08-unwrap-through-core-envelope-seam.md) — why unwrapping runs in Core before the pipeline rather than in transports or behaviors
  - [Support receiving CloudEvents only](decisions/2025-10-08-support-receiving-only.md) — why sending is deferred, and the requirements a sending design has to meet
  - [Reply to the CloudEvent `source` when sending is supported](decisions/2026-12-04-reply-to-source-when-sending.md) — how replies to CloudEvents are expected to work, and why `source` stays mapped to `NServiceBus.ReplyToAddress` until then

### Decisions recorded in pull requests

- Mapped types are written to `NServiceBus.EnclosedMessageTypes` in the format Core writes when it sends a message, and are registered in the message metadata registry so they resolve when Core does not load types by name — [#156](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/156)
- `IEnvelopeHandler` writes the unwrapped body into a pooled `IBufferWriter<byte>` instead of returning a new buffer — [NServiceBus#7585](https://github.com/Particular/NServiceBus/pull/7585)

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.
