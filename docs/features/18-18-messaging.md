# Messaging

The published connector package is `flektor-messaging`.

<a id="resumen"></a>
## Summary

The messaging connector provides bounded publish, batch publish, consume-window, and acknowledgement
operations over Kafka, AMQP 0-9-1, and Amazon SQS. Providers are selected and configured by the Host;
operator inputs never contain broker credentials. Delivery is at least once. Receipts and leases are
process-local, so a Host restart can redeliver unacknowledged messages.

The Kafka publish, batch publish, consume, and acknowledgement capability descriptors declare
`awaitsExternal`. The worker releases its executor slot while the provider waits on a broker and
reacquires it before processing the result.

<a id="ingress-and-business-messaging"></a>
## Ingress and business messaging

<a id="ejemplo-de-uso"></a>
## Usage example

Publish an inline payload to a named topic (capability `flektor.messaging.publish.v1`). The Host
derives `effect_key` from the workflow invocation; callers do not supply it.

```json
{
  "id": "publishOrderCreated",
  "operation": "FLEKTOR.MESSAGING:PUBLISH",
  "input": {
    "resource": "orders",
    "destination": "orders.created",
    "payload": {
      "kind": "inline",
      "value": { "orderId": 7 }
    }
  }
}
```

For `FLEKTOR.MESSAGING:PUBLISH_BATCH`, provide `resource` and an ordered `messages` array. The Host
derives a distinct stable `effect_key` for each message. A batch contains 1–100 messages and at most
16 MiB of aggregate payload data. Each result is in input order and contains either a confirmed
receipt or a typed per-message failure. Validation and capacity errors reject the whole batch.

```json
{
  "id": "publishOrders",
  "operation": "FLEKTOR.MESSAGING:PUBLISH_BATCH",
  "input": {
    "resource": "orders",
    "messages": [
      { "destination": "orders.created", "payload": { "kind": "inline", "value": { "orderId": 7 } } },
      { "destination": "orders.created", "payload": { "kind": "inline", "value": { "orderId": 8 } } }
    ]
  }
}
```

Evidence: [`connectors/messaging/src/lib.rs`](../../connectors/messaging/src/lib.rs) owns the neutral
contract; [`connectors/messaging/provider/src`](../../connectors/messaging/provider/src) owns Kafka,
AMQP, and SQS adapters.

Operator input fields use snake_case. Application header names follow the ASCII token grammar, are at
most 64 bytes, and cannot start with `flektor-`. A message accepts at most 16 headers, each value is at
most 1,024 bytes, and the aggregate header data is at most 16 KiB. Names are unique case-insensitively.
The provider adds `flektor-effect-key`; consumers should use it to deduplicate retries. Errors never
include payloads, header values, credentials, or broker addresses.

`key_hash` is the default partitioner. `round_robin` selects a broker partition for each message.
`explicit` requires a non-negative `partition`; when both `key` and `partition` are supplied, the
partition controls routing and the key remains on the message. AMQP and SQS do not have Kafka
partitions; they preserve the key in message metadata or use it as the SQS FIFO message group.

### Kafka Host binding

The Host profile selects a binding by `resource`. Bindings accept up to 16 `bootstrapServers`, a
security mode (`plaintext`, `tls`, or `sasl_tls`), `maxBytes` (1 byte–16 MiB, default 1 MiB),
`maxInFlight` (1–256, default 32), `maxInFlightBytes` (at least `maxBytes`, at most 256 MiB, default
32 MiB), and `deliveryTimeoutMs` (1–300,000, default 30,000). Plaintext is restricted to loopback.
DNS bootstrap and advertised broker names require TLS. The Host resolves and authorizes every
bootstrap and advertised broker address through egress, then pins the connection to the authorized IPs
while retaining the original hostname for TLS certificate verification. There is no system DNS
fallback for an unapproved name. Egress origins use `kafka://host:port` and must allow each broker.
SASL credentials and optional CA PEM arrive through Host secret handles.

Each logical `subscription` must map in its Host binding to an explicit `topic` and `groupId`. The
provider uses those values to subscribe and create the consumer group; it does not derive them from the
subscription name. Missing mappings are rejected as an unavailable destination.

Single and batch publish return `{ topic, partition, offset, timestampMs, effectKey }` receipts only
after broker confirmation. A timeout after enqueue produces `MESSAGING_OUTCOME_UNCERTAIN`; queue
exhaustion is retryable `MESSAGING_BACKPRESSURE`. The default key is the effect key when no key is
provided. A retry after an uncertain result may duplicate a message because Kafka does not offer lookup
by effect key; consumers must deduplicate by that header.

### AMQP 0-9-1 Host binding

Configure `endpoint`, `usernameHandle`, `passwordHandle`, optional `caPemHandle`, and a `subscriptions`
map from subscription names to queues. `maxBytes` defaults to 1 MiB and is capped at 16 MiB;
`maxInFlight` defaults to 32 and is capped at 256; `timeoutMs` defaults to 30,000 and is capped at
300,000. Remote endpoints require `amqps://`. Local loopback may use `amqp://` for development and
service tests. Egress authorizes the endpoint and the connector dials an authorized address while TLS
verifies the configured hostname. Credentials and custom CA material are resolved only from Host
secret handles.

The provider declares publisher confirms and returns a receipt after the broker confirms publication.
Consume uses bounded AMQP prefetch; delivery tags identify explicit ACK leases. The workflow Host must
make the workflow result durable before acknowledging the lease. Connection or channel loss can
redeliver unacknowledged messages.

### Amazon SQS Host binding

Configure `endpoint`, `region`, `accessKeyIdHandle`, `secretAccessKeyHandle`, named queue URLs, and a
`subscriptions` map to queue names. Remote endpoints require HTTPS; HTTP is accepted only for local
loopback services. The endpoint and queue URLs must share an origin, and egress authorization pins
requests to approved addresses while TLS retains the endpoint hostname. The current signer uses static
access-key and secret-key handles; session-token credentials are not supported.

SQS payloads are carried in a bounded base64 envelope with headers and the effect key. The payload cap
is 740 KiB. A publish batch is split by queue into SQS requests of at most 10 entries and reports each
message result in input order. Consume uses long polling (up to 20 seconds per SQS receive, per the
[AWS long-polling guidance](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/best-practices-setting-up-long-polling.html)), sets the
visibility timeout from `lease_ms`, and `ack.v1` deletes the message. Receipt handles expire with the
visibility timeout and are process-local. SQS has no partition or global ordering. For FIFO queues, the
effect key is the deduplication ID within SQS's five-minute deduplication interval ([AWS FIFO deduplication
semantics](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html)); `key` supplies the
message group ID, otherwise `fifoGroupId` is used.

### Claim-check for large messages

Each Kafka topic, AMQP destination, or SQS queue can opt into claim-check through its provider
binding's `claimChecks` map. The map key is the configured topic, destination, or queue alias.
Payloads above `thresholdBytes` are stored in the configured S3-compatible bucket and replaced by a
versioned pointer; smaller payloads keep the existing inline behavior. The default resolution bound
is 16 MiB, and `maxResolvedBytes` accepts at most 64 MiB. Both the publish path and the consume
path enforce the provider's bounded payload limits.

```json
{
  "claimChecks": {
    "orders.created": {
      "thresholdBytes": 262144,
      "maxResolvedBytes": 16777216,
      "store": {
        "bucket": "workflow-objects",
        "keyPrefix": "messaging/claims",
        "endpoint": "https://s3.example.net",
        "region": "us-east-1",
        "awsCredentials": {
          "accessKeyIdHandle": "@secret.S3_ACCESS_KEY",
          "secretAccessKeyHandle": "@secret.S3_SECRET_KEY"
        }
      }
    }
  }
}
```

The provider resolves both AWS credentials only through Host secret handles and authorizes the S3
origin through Host egress before pinning requests to approved addresses. Custom HTTP endpoints are
allowed only on loopback for local development. The provider never assumes workload-role credentials
or depends on the S3 connector. Configure a bucket lifecycle rule that retains objects long enough
for the queue's maximum delivery, retry, and dead-letter period. The provider does not delete
objects; an upload followed by a failed broker publish can leave an orphan for that lifecycle rule.

The default `flektor` format carries object size and SHA-256 in the envelope. Consumers resolve and
verify the object before returning the message to the workflow. Missing objects, digest mismatches,
and oversized references return stable claim-check errors and leave the broker delivery
unacknowledged so its retry and dead-letter policy applies. For SQS only, `format: "awsExtendedClient"`
uses the AWS `PayloadS3Pointer` body and the `ExtendedPayloadSize` Number attribute, and accepts the
legacy `SQSLargePayloadSize` attribute. AWS-compatible pointer mode requires a UTF-8 payload and
does not include Flektor's digest verification. Keep SQS within its ten-message-attribute limit.

### Shared consume and acknowledgement behavior

`FLEKTOR.MESSAGING:CONSUME_WINDOW` returns a bounded window of messages with a `PayloadRef`, headers,
and an opaque lease receipt. `max_messages` is 1–10,000, `max_bytes` is 1 byte–512 MiB, and
`max_wait_ms` and `lease_ms` are 1–120,000 milliseconds. A provider may impose lower bounds such as
SQS's 10-message receive limit. Payload artifacts are size- and digest-checked and streamed through the
Host artifact store.

`FLEKTOR.MESSAGING:ACK` accepts 1–10,000 receipts after the workflow result is durable. Kafka commits
only the contiguous acknowledged prefix per partition. AMQP ACKs the delivery tag; SQS deletes the
receipt handle. Receipts from an earlier Host process are unknown, and uncommitted messages can be
redelivered after restart. The connector does not promise exactly-once delivery or an atomic commit
with the workflow store.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

The connector validates workflow input before crossing the Host-owned boundary. Request and response
schemas are versioned in the capability catalogue and exercised by the Rust Host tests.

#### `flektor.messaging.publish.v1`

- **Request:** `resource`, `destination`, `payload`, and Host-derived `effect_key`; optional `key`, `headers`, `partitioner`, and `partition`.
- **Response:** Confirmed receipt `{ topic, partition, offset, timestampMs, effectKey }`.
- **Limits:** Header and binding limits are described above. Inline payloads retain the generic 256 KiB
  cap; artifacts may use the provider binding limit. No exactly-once, global ordering, or atomic commit
  with the workflow store is promised.
- **Errors:** Stable codes include `MESSAGING_CONFIG_INVALID`, `MESSAGING_INVALID_REQUEST`,
  `MESSAGING_AUTH_FAILED`, `MESSAGING_AUTHORIZATION_DENIED`, `FLEKTOR.EGRESS.DENIED`,
  `MESSAGING_DESTINATION_NOT_FOUND`, `MESSAGING_PAYLOAD_TOO_LARGE`,
  `MESSAGING_PAYLOAD_INTEGRITY`, `MESSAGING_BACKPRESSURE`, `MESSAGING_TIMEOUT`,
  `MESSAGING_CANCELLED`, and `MESSAGING_OUTCOME_UNCERTAIN`.
- **Fixtures:** [request](../../connectors/messaging/tests/fixtures/capability-messaging-publish.request.json),
  [response](../../connectors/messaging/tests/fixtures/capability-messaging-publish.response.json).
- **Example Host:** [`messaging_publish_host_example_executes_operator`](../../connectors/messaging/provider/tests/promotion.rs).

#### `flektor.messaging.publish_batch.v1`

- **Request:** `resource` and 1–100 messages, each with `destination`, `payload`, and optional key,
  headers, and partition selection. Aggregate payload data is at most 16 MiB.
- **Response:** Ordered `results`, each with a confirmed receipt or a typed per-message failure.
- **Limits:** SQS splits requests at 10 messages and may return partial failures; provider payload caps
  still apply. Capacity and validation errors reject the whole batch.
- **Effect keys:** The Host derives one stable key per input message. Consumers can deduplicate by
  `flektor-effect-key` or the provider's equivalent message metadata.

#### `flektor.messaging.consume.v1`

- **Request:** Required `subscription`, `max_messages` 1–10,000, `max_bytes` 1 byte–512 MiB,
  `max_wait_ms`/`lease_ms` 1–120,000 ms, optional `payload_mode`, and `ack_mode` (`explicit` by default).
- **Response:** `{ messages }`, each containing a process-local lease receipt, `PayloadRef`, and
  validated string headers. `leaseExpiresAt` is Unix epoch milliseconds.
- **Limits:** Providers may impose a smaller receive count. SQS receives at most 10 messages per API
  request; AMQP prefetch and Kafka in-flight windows respect Host binding limits.
- **Errors:** Typed codes distinguish invalid input, denied egress/auth/ACL, missing destination,
  oversized payload, timeout, cancellation, backpressure, lease expiry/unknown, rebalance, and uncertain
  commit.

#### `flektor.messaging.ack.v1`

- **Request:** A non-empty batch of 1–10,000 consume receipts.
- **Response:** `{ acknowledged, committedOffsets }`; only Kafka reports committed offsets.
- **Limits:** Kafka commits the contiguous acknowledged prefix. AMQP and SQS acknowledge broker-owned
  delivery handles. Receipts are process-local; after Host restart, an uncommitted message can return.

## First-party release packages

The private package `flektor-connector-messaging-provider` builds opt-in Kafka, AMQP, and SQS features.
The publication catalog includes all three provider features and the `PUBLISH_BATCH` operator. Each
platform release must build only the provider features supported by that target.
