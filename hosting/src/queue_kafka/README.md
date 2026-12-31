# Kafka queue and ingress provider

The `queue-kafka` feature of `flektor-host` provides Kafka to the Host. It is off by default,
because it links librdkafka, OpenSSL, and SASL. The `jobQueue` and `eventSources` sections of the
Host options compose it in a build with the `kafka` feature of `flektor-sdk`. `KafkaQueueBundle` owns the internal job relay and queue consumer; `KafkaEventSource`
owns an independently configured source topic, consumer group, credentials, and binding registry.
The event ingress constructor rejects a topic equal to the internal jobs topic. Business
`flektor-messaging` remains a separate workflow connector.

## Internal job queue

`KafkaQueueBundle` composes the private `JobQueue`, `JobConsumer`, `QueueObservationPort`, and
PostgreSQL outbox relay. When its `JobQueue` is attached through `QueueBundle`, `HostBuilder` manages
the provider lifecycle: it starts the relay after Host admission, quiesces it during drain, and
releases the Kafka consumer group on shutdown. `relay_resource()` remains available for direct
resource composition. The Kafka provider remains an explicit opt-in input to Host profiles.
PostgreSQL transition jobs are inserted atomically with their transition;
direct queue calls persist in their own outbox transaction. The relay publishes at least once with
producer idempotence, while PostgreSQL remains the transition and claim authority. The runtime
obtains execution fencing from that authority after receiving a stable job identity.

The provider requires bounded topic topology, authenticated TLS/SASL for production,
and secret handles for credentials and optional CA material. Queue observations expose broker lag,
outbox depth, in-flight bytes/count, and health. Catalogued `flektor_kafka_*` metrics use only the
fixed `provider=kafka` label. Kafka service tests require `FLEKTOR_TEST_SERVICES=1` and Docker;
`hosting/tests/kafka_queue.rs` covers rebalance, ambiguous publish response, duplicate delivery,
backpressure, cancellation, deadline expiry, and capacity resumption. The cross-layer durable
deduplication scenario is `apps/playground/tests/kafka_delivery_authority.rs`.

`KafkaEventSource::run_once` decodes bounded `EventEnvelope` records, maps Kafka topic/partition/
offset to `IngressEnvelope`, and delegates through `RuntimeEventSource`. It commits an offset only
after a successful durable ingress receipt or a durable quarantine receipt. Disabled, retired, and
missing bindings pause the assigned partitions without advancing offsets; a later active binding
revision can resume the source. Transient errors return a bounded exponential retry delay.

`PostgresQuarantineStore` stores the poison code, SHA-256 digest, byte count, Kafka position, and
payload reference in migration 0021. Raw payload bytes expire after seven days by default; the
retention is configurable from one second through 365 days and bounded expiry sweeps retain the
receipt metadata. Diagnostics never include event payloads or topic identifiers.

The provider remains opt-in and is not registered automatically by the production Host profile.
Tenant-scoped `ReprocessQuarantined` requires `ingress.reprocess`, mandatory audit, and an
idempotent command receipt. Metrics use the bounded catalog. Host lifecycle management
waits for in-flight receipts during shutdown and expires payloads with bounded sweeps; Kafka and
PostgreSQL conformance covers both receipt/offset failure boundaries.

Source owners are `hosting/src/queue_kafka/ingress.rs` and `hosting/src/storage_postgres_implementation/quarantine.rs`.
Focused tests are the `ingress.rs` unit tests, `hosting/tests/kafka_ingress.rs`, and
`hosting/tests/postgres/postgres_quarantine.rs`. Service tests use
`FLEKTOR_TEST_SERVICES=1` and Docker.
