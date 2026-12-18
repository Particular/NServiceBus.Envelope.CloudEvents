# Skip regular NServiceBus messages in permissive mode

## Context

Permissive JSON structured mode exists for CloudEvents producers that cannot set a `Content-Type` of `application/cloudevents+json`. It recognizes a CloudEvent from the body alone: any JSON object with a `type` property, compared case-insensitively, with numeric values accepted.

A regular NServiceBus message serialized with `System.Text.Json` is also a JSON object. A message contract with a top-level `Type` property therefore matches on the body alone. `Type` is a common property name, and an enum `Type` serializes as a number, which permissive mode accepts.

Once the handler claimed such a message, it overwrote `NServiceBus.EnclosedMessageTypes` with the `Type` value and `NServiceBus.MessageId` with any top-level `Id`, and wrote the body from `data` or `data_base64`. When neither was present the body came out empty. Core skips deserialization for an empty body, so the message was acknowledged with no handler running and nothing logged above Debug. With the outbox enabled, the top-level `Id` became the deduplication key, so a different message that reused it was dropped as a duplicate. [#183](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/issues/183) reports both.

The endpoint that enables permissive mode receives both kinds of traffic on the same receive path: external CloudEvents, its own `SendLocal` messages, saga timeouts, and delayed retries. Permissive mode cannot require `Content-Type`, because producers that cannot set it are the reason the mode exists, so the signal that separates the two kinds of traffic has to come from somewhere else.

## Decision

In permissive mode, the JSON structured handler returns `null` when the incoming transport headers contain `NServiceBus.EnclosedMessageTypes`, before it parses the body. [`SerializeMessageConnector` writes that header when Core serializes any outgoing message](https://github.com/Particular/NServiceBus/blob/master/docs/enclosed-message-types.md#what-core-writes), so its presence marks the message as regular NServiceBus traffic. Returning `null` lets Core try the next handler and, when none claims the message, process it as it arrived.

The check applies only to permissive mode. Strict mode keeps its `Content-Type` gate, which names the format explicitly.

The default order of `EnvelopeUnwrappers` puts the JSON structured handler last, after HTTP binary and AMQP binary, so the handlers that recognize a CloudEvent from headers get the first chance at every message.

## Consequences

- Regular NServiceBus messages reach their handlers with permissive mode enabled, the same as with it disabled.
- A CloudEvents producer that copies an `NServiceBus.EnclosedMessageTypes` header onto its events is no longer unwrapped. Accepted: no CloudEvents binding puts NServiceBus headers on an event, and a producer that does is already sending NServiceBus messages.
- The `nservicebus.envelope.cloud_events.received.unwrapping_attempt` counter no longer counts regular NServiceBus messages in permissive mode, because the handler rejects them before parsing. A dashboard that reads the counter as messages received sees a drop. Accepted; the counter counts CloudEvent unwrap attempts.
- Reordering changes which handler claims a message that matches more than one mode. An HTTP binary CloudEvent whose body happened to be a JSON object with a `type` property was claimed by the JSON structured handler in permissive mode; the HTTP binary handler now claims it, which is what the producer intended.
- Users who want the previous order re-insert the JSON structured handler first. The reordering is a default, not a constraint.

## Alternative approaches

- Require `data` or `data_base64` in permissive mode, as strict mode does. This removes the empty-body case, but a CloudEvent without data then goes to the error queue instead of being handled, and a regular message that has a top-level `Data` property is still unwrapped and fails deserialization into the error queue.
- Skip permissive parsing when `NServiceBus.Version` is present. The same class of signal, but `NServiceBus.EnclosedMessageTypes` is the header whose value the envelope handler overwrites and the header the envelope handler contract tells handlers to set, so checking it addresses the collision directly.
- Require `id` and `source` in permissive mode. This makes false matches rarer, but producers that omit either stop being unwrapped, which breaks users the mode was built for.
- Rely on the header check alone and leave the order unchanged. The header check covers messages that NServiceBus sent; the order covers a binary-mode CloudEvent whose body looks structured. Both are cheap and they cover different messages.
