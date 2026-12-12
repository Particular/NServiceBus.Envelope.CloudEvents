# Implement CloudEvents as Core envelope handlers without an SDK

## Context

Endpoints need to handle CloudEvents that cloud infrastructure delivers to their input queue, such as Azure Blob Storage events delivered by Event Grid to Azure Service Bus, and S3 notifications delivered to Amazon SQS. A CloudEvent can arrive in the [JSON format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md) in structured content mode, or in binary content mode under the [HTTP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md) or [AMQP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/amqp-protocol-binding.md) binding, depending on the producer and the transport.

Core runs envelope handlers between the transport and the incoming pipeline. [Unwrap envelopes in Core before the incoming pipeline](https://github.com/Particular/NServiceBus/blob/master/docs/decisions/2025-10-01-unwrap-envelopes-in-core-before-the-incoming-pipeline.md) records why unwrapping runs there rather than in transports, in a behavior, or in a translation endpoint.

The package runs on the receive path for every message that the endpoint receives, including regular NServiceBus messages that no handler unwraps.

## Decision

The package implements one `IEnvelopeHandler` per content mode: JSON structured, HTTP binary, and AMQP binary. `CloudEventsFeature` registers them through `AddEnvelopeHandler<T>()` in the order of `CloudEventsConfiguration.EnvelopeUnwrappers`, which users can change. Transports and the pipeline are not changed.

The handlers parse the JSON format with `Utf8JsonReader` and read binary mode attributes from the headers. The package has no dependency on a CloudEvents SDK.

[#22](https://github.com/Particular/NServiceBus.Envelope.CloudEvents/pull/22) implements the decision. [How receiving works](../receiving.md) describes the resulting behavior.

## Consequences

- The handlers need no transport changes, but what a transport can deliver to them depends on how it maps native message properties, such as Azure Service Bus application properties or Amazon SQS message attributes, to headers. Accepted for receiving; the differences are:
  - Binary mode needs the CloudEvents attribute headers. The handlers recognize a binding by its prefix, not by the transport. The Google Pub/Sub binding and the RabbitMQ binding that Knative maintains both use `ce-`, which the HTTP binary handler reads. CloudEvents defines no binding for Amazon SQS or the SQL transport, so `ce-` attributes or headers there are a convention of this package. Amazon SQS attribute names cannot contain `:`, so AMQP binary mode cannot arrive through Amazon SQS.
  - Strict structured mode needs the `NServiceBus.ContentType` header. Azure Service Bus and RabbitMQ set it from the native content type. On other transports, the producer has to set a header or attribute with that name, or the endpoint uses permissive mode.
  - Each transport converts typed native values to strings in its own way. RabbitMQ converts an AMQP timestamp to the NServiceBus wire format, which the handlers cannot parse as `time`. Azure Service Bus uses the .NET `ToString()` of the value, which depends on the current culture and drops the offset of a UTC `DateTime`.
  - Permissive structured mode recognizes a CloudEvent from the body alone.
- Users can remove, add, and reorder content modes per endpoint, for example to disable binary mode or to try a permissive JSON parser first.
- The package owns the parsing code and its conformance with the specification. In return, it adds no dependency for users and no SDK object allocations on the receive path.

## Alternative approaches

- The CloudNative.CloudEvents SDK or the CloudEvents types in Azure.Messaging. They parse and validate CloudEvents, which reduces the code the package owns. They were rejected to keep the dependency surface small and to avoid their allocations on the receive path.
- One envelope handler that detects the content mode itself. This would run one parse per message instead of trying handlers in order. It was rejected because separate handlers let users choose and order the content modes, and each handler stays specific to one part of the specification.
