# CONN-08: Claim-check for large message payloads

**Outcome:** Implemented.

**Context:** A message larger than the transport limit fails today with MESSAGING_PAYLOAD_TOO_LARGE. The claim-check pattern stores the body in an object store and sends a small reference in its place; the consumer resolves the reference before the workflow sees the message. This RFC adds an opt-in claim-check per messaging destination for publish and consume, with a versioned envelope, digest verification, bounded reads, and an interoperable mode for SQS consumers that use the AWS extended client format.

**Decision:** Complete 2026-12-14. Kafka, AMQP, and SQS provider bindings support opt-in claim-check publish and consume, including bounded S3-compatible object access, digest validation, stable errors, and the SQS AWS extended-client wire format. The selected credential source is explicit access-key and secret-key handles resolved through SecretHandleResolver. Unit coverage passed locally; Docker-backed LocalStack SQS claim-check promotion passed 1/1 within the complete 4/4 messaging promotion suite. Exact-SHA CI remains pending.

**Evidence:** Unit tests passed locally. The Docker-backed LocalStack SQS claim-check promotion passed 1/1, exercising the SQS AWS extended-client reference round trip and rejection of invalid references. The complete Kafka, RabbitMQ, ElasticMQ, and LocalStack messaging promotion target passed 4/4 tests. Exact-SHA CI remains pending.

**Consequences:** Opt-in per destination; destinations without claimCheck behave as today. A claim-checked message adds one object write on publish and one object read on consume. Resolution streams into the existing artifact path, so peak memory stays bounded by maxResolvedBytes.

**Source:** [`docs/RFC/RFC-CONN-08-message-claim-check.md`](../../RFC/RFC-CONN-08-message-claim-check.md). **Related commit:** ["246788617b73"](https://github.com/flektor-io/flektor/commit/246788617b73b6541b496d2a77e045ac22dba1a5).
