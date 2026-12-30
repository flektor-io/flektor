# RFC 0004: Kafka job queue and event ingress

- **Status:** Draft
- **Target:** 0.1.3
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md), the `quarantine` module for ingress

## Summary

Let a Host dispatch its internal jobs through Kafka, and consume business events from Kafka topics.
These are two independent settings.

## Current state

`infrastructure/queue/kafka` provides `KafkaQueueBundle` (job queue, consumer, queue observation, and
a PostgreSQL outbox relay) and `KafkaEventSource`. The `kafka` Cargo feature is off. Only the
playground and the cluster tests compose it. The `flektor-messaging` connector is separate.

## Configuration

```ts
jobQueue: {
  backend: 'kafka',
  bootstrapServers: 'b-1.msk:9096,b-2.msk:9096',
  topic: 'flektor.payments.jobs',
  groupId: 'flektor-payments',
  topology: { partitions: 12, replicationFactor: 3, retentionMs: 604800000 },
  security: {
    protocol: 'saslTls',
    mechanism: 'SCRAM-SHA-512',
    username: secretRef('vault:kafka/payments#username'),
    password: secretRef('vault:kafka/payments#password'),
  },
},
eventSources: [{
  backend: 'kafka',
  name: 'orders',
  topic: 'orders.events',
  groupId: 'flektor-orders',
  bootstrapServers: 'b-1.msk:9096',
  security: { protocol: 'tls' },
}]
```

Limits are those of `KafkaOptions::validate`. `durable-production` requires authenticated TLS.
Mechanisms: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`. MSK IAM authentication is not supported.

## Job queue

- Requires PostgreSQL. `KafkaQueueBundle::connect` takes a `PostgresJobOutbox`.
- Registered with `queue_bundle`, which also manages the relay lifecycle. Register
  `queue_observation` too.
- Delivery is at least once. PostgreSQL stays the transition and claim authority, so a duplicate
  delivery cannot commit twice.
- The relay identity is derived from the engine instance.
- `ensure_topic` creates the topic. A Host without that permission must accept an existing topic
  whose topology matches, and fail otherwise. Verify this behavior.

## Event ingress

- `KafkaEventSource::connect` needs a runtime event source, a source-binding registry, and a
  quarantine store. The Host composes the first two by default. The third is
  `PostgresQuarantineStore`, so the `quarantine` module must be connected in 0.1.3.
- The source topic must differ from the jobs topic.
- A Host task calls `run_once` in a managed loop. Offsets are committed only after a durable ingress
  or quarantine receipt.
- Source bindings must be registrable from both SDKs. See [RFC 0006](0006-http-ingress.md).

## Failures

A broker outage leaves transitions in the outbox. Existing outbox age warnings and the pause of new
starts apply. Readiness turns not ready when the consumer cannot join its group.

## Migration

Switching the queue backend on a database with pending jobs is unsafe until a test proves that
neither backend strands them. Procedure: drain, stop all Hosts, change the setting, start. All Hosts
of one database use the same backend and topic. Rollback follows the same steps.

## Packaging

`librdkafka`, OpenSSL, and SASL are native dependencies, built with CMake on Windows. See the size
gate in [RFC 0001](0001-adapter-exposure-model.md).

## Testing

The existing Kafka service tests, plus TypeScript end to end, rebalance with two Hosts, broker
outage, duplicate delivery, poison message to quarantine, missing ACL, and backend switch.
