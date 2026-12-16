# Require a globally unique CloudEvent id

## Context

The handlers set `NServiceBus.MessageId` to the CloudEvent [`id`](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#id). The specification makes only `source` plus `id` unique, while NServiceBus expects message IDs to be globally unique. When two producers reuse an `id`, the Outbox drops the second event, and ServiceControl shows only one of the two ([#182](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/182)).

Any change to the message ID, such as deriving it from `source` and `id`, changes the Outbox key for every CloudEvent. Events that were processed before the change and are delivered again afterward are then processed again. No user has reported producers that reuse an `id`. Internal context was consulted.

## Decision

The package deviates from the specification: the CloudEvent `id` alone is the message ID and must be globally unique. The [CloudEvents documentation](https://docs.particular.net/nservicebus/cloudevents#message-identity) states this requirement ([docs.particular.net#8798](https://github.com/Particular/docs.particular.net/pull/8798)).

Support for `source` plus `id` waits for user demand, collected on [#189](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/189).

## Consequences

- Users whose producers reuse an `id` across sources cannot use the package as is. Mitigation: [#189](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/189) shows an envelope handler that derives the message ID from `source` and `id`. Accepted until demand is clear.
- Users who miss the documented requirement can lose events silently when the Outbox is enabled. Accepted; the documentation states it as a warning.
- Existing users see no change in message IDs and no duplicates from an upgrade.

## Alternative approaches

- Derive the message ID from `source` and `id` by default. This follows the specification, but every current user would reprocess events that are delivered again across the upgrade.
- Make the message ID strategy configurable. It needs public API, and affected users would have to know that they are affected. This is the likely response if [#189](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/189) shows demand.
- Let Core use a separate deduplication key or a scoped identity. This fixes the problem beyond the Outbox, but needs changes in Core, the Outbox persisters, and ServiceControl.