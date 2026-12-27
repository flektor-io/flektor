<a id="data-plane-declarativo"></a>
# Declarative data plane

<a id="contrato"></a>
## Contract

`flektor-data-plane` is an official connector: a package of declarative operators for ETL and CDC.
It depends directly on the neutral `flektor-plugin-api` contract, re-exported by the SDK as
`flektor_sdk::plugins::api`. It does not import `flektor-host-support`, SQLx, or providers. The host
installs the package and provides the `data_plane` service with its versioned capabilities:

| Operation | Capability | Responsibility |
| --- | --- | --- |
| `FLEKTOR.DATA_PLANE:QUALITY` | `flektor.data_plane.quality.v1` | Validates a tabular payload/artifact and produces an artifact, counts, fingerprint, and quarantine. |
| `FLEKTOR.DATA_PLANE:LOAD` | `flektor.data_plane.load.v1` | Applies the quality gate and commits a batch idempotently. |
| `FLEKTOR.DATA_PLANE:CDC_WINDOW` | `flektor.data_plane.cdc_window.v1` | Retrieves a bounded, fenced window of changes. |

The commit node is explicit: `LOAD` receives `BatchIdentity`, an artifact, a destination, a quality
policy, and optional CDC metadata. There is no root `workflow.dataPlane` block or semantics implied
by annotations.

The v1 catalog includes Data Plane. Its component environment metadata declares PostgreSQL 17, the
version used by the checked-in conformance fixture, and Linux, macOS, and Windows targets. Activation
checks the operating-system list; it does not install PostgreSQL. The manually started connector
promotion workflow runs `connectors/data-plane/provider/tests/promotion.rs` against PostgreSQL and archives the
result. Local promotion passed 9/9 against PostgreSQL 17. The package is operational when the opt-in
`data-plane-postgres` feature is selected; it remains off by default. Provider source line coverage is
85.05%, above the 85% promotion threshold.

<a id="ejemplo-de-uso"></a>
## Usage example

Example: `LOAD` a batch using a profile-based destination and a connection string supplied through a secret.

```json
{
  "id": "loadOrdersBatch",
  "operation": "FLEKTOR.DATA_PLANE:LOAD",
  "input": {
    "batch": {
      "pipelineId": "orders",
      "logicalPartition": "0",
      "sourceSnapshot": {
        "kind": "snapshot",
        "id": "etag",
        "takenAt": "2026-01-01T00:00:00Z"
      },
      "startPosition": {
        "watermark": "1",
        "tieBreaker": "1",
        "sourceVersion": "v1"
      },
      "endPosition": {
        "watermark": "2",
        "tieBreaker": "2",
        "sourceVersion": "v1"
      },
      "destinationProfile": "postgres.orders"
    },
    "artifact": {
      "digest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    },
    "destination": {
      "profile": "postgres.orders",
      "table": "public.orders",
      "connectionString": "@secret.PG_URL"
    }
  }
}
```

Evidence: `connectors/data-plane/src/lib.rs` for validation and
`connectors/data-plane/provider/src/{lib,postgres,quality,bin}` for the adapter, quality backend,
and sidecar.

<a id="identidad-calidad-y-secretos"></a>
## Identity, quality, and secrets

`BatchIdentity` contains the pipeline, partition, snapshot, start/end positions, and destination
profile. The host computes `batch_<sha256>` with `BatchIdentity::batch_key`. Artifacts should be
the boundary for large loads; full rows are not stored in durable state. `QUALITY` emits
`schemaFingerprint`, `rowCount`, `validRows`, `invalidRows`, `quarantineArtifact`, and
`reportDigest`, as defined by the provider.

A quality gate below `maxInvalidRows` produces `warn`. Above the threshold, `fail` rejects the load,
while `quarantine` loads only valid rows and requires a dead-letter destination. Destinations accept
stable profiles, and `connectionString` must be an `@secret.NAME` handle. The host resolves the
handle during invocation and never persists its value in snapshots, journals, outputs, or errors.
`LOAD` carries an invocation ID and effect key and declares safe identity-based retry; `QUALITY`
is unsafe and `CDC_WINDOW` is read-safe. These descriptor policies are enforced by workflow
validation. The provider maps host capability errors to stable `DATA_*` codes, applies the registered
Host timeout/row/byte/connection ceilings where requests expose corresponding numeric limits, and
does not include payload or credential text in diagnostics.

The Data Plane Host backend owns its PostgreSQL connection pool and lifecycle separately from the
SQL connector. A Host may reuse the PostgreSQL client dependency, but does not share pool state or
connection limits between those providers.

<a id="commit-retry-y-cdc"></a>
## Commit, retry, and CDC

The host-side adapter lives in `flektor-host-support::data_plane::capability`. Its
`DataPlaneCapabilityInvoker` preserves execution/invocation/node identity, attempt, idempotency key,
metadata, and handles, and converts JSON into typed requests. A host implementation must connect
`DataPlaneCapabilityBackend` to `EtlCoordinator`, `CdcStateCoordinator`, `DurableConsumer`, an
artifact store, SQL ports, and a durable ledger authority. The in-memory `LoadLedger` is reserved
for tests and simulations.

The Rust `conformance` profile already provides this composition through `DataPlaneHostBackend`: it
uses a state store, durable ledger, artifact store, quality/CDC ports, fencing, and the host SQL
port. The TypeScript suite sends `BatchIdentity`, `ArtifactRef`, and complete CDC positions; the SDK
does not fabricate a digest, checkpoint, or commit result.

Retrying the same identity must return `committed` or `already_committed`; a different digest or
schema fingerprint produces `BATCH_KEY_CONTENT_MISMATCH`, and a stale generation produces
`EPOCH_FENCED` or `FENCING_TOKEN_STALE`. In CDC, the checkpoint advances only after a load is
confirmed or recognized as already committed. By default, an empty window suspends and requires a
host-managed wake; the retention policy is explicit and defaults to fail.

The consumer's durable controls prepare candidate snapshot and journal values, write with the
expected revision, and only then publish the in-memory state. If CAS fails, the consumer keeps its
previous snapshot and lease; exhausting the fencing epoch produces a typed error instead of
overflowing the counter. Tests are beside `cdc/consumer.rs` and `cdc/lease.rs`.

The guarantee for the external provider remains at-least-once. There is no universal exactly-once
promise or distributed transaction across the ledger and PostgreSQL.

<a id="evidencia-y-límites"></a>
## Evidence and limits

- Package and validators: `connectors/data-plane/src/lib.rs`; host-owned adapter:
  `connectors/data-plane/provider/src/lib.rs`.
- Shared write identity, retry, error, cancellation, redaction, and bounded-result contracts:
  `plugins/api/src/api/neutral/data_provider_support.rs`; package ceilings are registered under
  `connectors.flektor-data-plane.*` and enforced by `sdk/rust/src/host/connector_limits.rs`.
- Host-side bridge and typed contracts: `hosting/src/support/host_support/data_plane/capability.rs`.
- Coordination primitives: `hosting/src/support/host_support/data_plane/etl/` and `cdc/`.
- Contract scenario: `apps/playground/src/scenarios/level_16_data_plane.rs`.

`FLEKTOR.SQL:QUERY` retains its query/execution semantics and does not gain idempotency merely by
coexisting with this package.
### Host capability contract

The connector validates its workflow input before crossing this host-owned boundary. Request and response examples are the linked JSON fixtures exercised by the Rust Host tests below.

**Host obligations.** See the [shared Host capability obligations](18-connectors.md#shared-host-capability-obligations) and the operation-specific limits below.

#### `flektor.data_plane.quality.v1`

- **Request:** `source` is a required JSON value; exactly one of `schema` (object) or `schemaRef` (JSON value) is required. Optional `quarantine` is an object with required string `profile` and `key`. Inline source JSON is at most 4 MiB.
- **Response:** Host JSON object with `artifact` (artifact reference) and integer `invalidRows`; the connector passes it through.
- **Limits:** Bound source/row/byte work, resolve artifact and schema references in the host, and do not include payload contents in errors or telemetry.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `FLEKTOR.DATA_PLANE.PAYLOAD_TOO_LARGE`, `FLEKTOR.DATA_PLANE.INPUT_ENCODE_FAILED`; host failures remain typed `OperatorError` values and must not disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/data-plane/tests/fixtures/capability-data-plane-quality.request.json), [response](../../connectors/data-plane/tests/fixtures/capability-data-plane-quality.response.json).
- **Example Host:** [`data_plane_quality_host_example_executes_operator`](../../connectors/data-plane/provider/tests/promotion.rs).

#### `flektor.data_plane.load.v1`

- **Request:** Required `batch` and `artifact` are JSON values; `destination` is an object with required string `profile` and `table`. Optional `destination.connectionString` is an `@secret.NAME` handle; optional `quality` and `cdc` are JSON values.
- **Response:** Host JSON object with string `status` (for example `committed` or `already_committed`) and string `batchKey`.
- **Limits:** Use the durable load ledger and the batch identity as the idempotency boundary; fence stale writers, keep large rows in artifacts, and advance CDC only after confirmed commit.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `BATCH_KEY_CONTENT_MISMATCH`, `EPOCH_FENCED`, `FENCING_TOKEN_STALE`; host failures remain typed `OperatorError` values and must not disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/data-plane/tests/fixtures/capability-data-plane-load.request.json), [response](../../connectors/data-plane/tests/fixtures/capability-data-plane-load.response.json).
- **Example Host:** [`data_plane_load_host_example_executes_operator`](../../connectors/data-plane/provider/tests/promotion.rs).

#### `flektor.data_plane.cdc_window.v1`

- **Request:** Required `subscriptionId`, `pipelineId`, `sourceProfile`, and `shard` are strings; `maxChanges` is a positive integer. Optional `retentionPolicy` is `fail`, `reseed_from_snapshot`, or `skip_with_record` (default `fail`); `emptyWindow` is `suspend` or `complete` (default `suspend`).
- **Response:** Host JSON object with `artifact` and `batch`/`cdc` metadata as JSON values plus string `batchKey`; the host bounds the returned change window.
- **Limits:** Enforce `maxChanges`, lease and retention policy; use fencing for checkpoints and do not advance them before the associated load commits.
- **Errors:** `CAPABILITY_UNAVAILABLE`, `EPOCH_FENCED`, `FENCING_TOKEN_STALE`, host-specific typed CDC errors; host failures remain typed `OperatorError` values and must not disclose secret or payload contents.
- **Fixtures:** [request](../../connectors/data-plane/tests/fixtures/capability-data-plane-cdc-window.request.json), [response](../../connectors/data-plane/tests/fixtures/capability-data-plane-cdc-window.response.json).
- **Example Host:** [`data_plane_cdc_window_host_example_executes_operator`](../../connectors/data-plane/provider/tests/promotion.rs).

<a id="postgres-provider"></a>
## PostgreSQL provider

The private Host-owned provider in `connectors/data-plane/provider` implements bounded SQL
extraction/load and finite logical-replication windows when the optional Rust SDK feature
`data-plane-postgres` is enabled. The feature remains off by default. It uses its own source and
destination pools and does not share SQL connector pool state.

The provider enables `flektor-host/host-support` for its CDC, ETL, and audit adapters without
enabling the embedded `host` feature. Its normal Cargo graph excludes `flektor-runtime`,
`flektor-core`, and `flektor-host`; it also declares `sqlx/chrono` directly for
PostgreSQL timestamp decoding..

`PostgresDataPlaneSettings` uses `connectionProfiles` and optional `cdcProfiles`. Every connection
profile requires a `dsnSecretHandle` such as `@secret.PG_SOURCE`; literal DSNs are rejected. The
resolved DSN must use `sslmode=verify-full`. Host egress authorization runs before connection and
the selected address is pinned for the pool. Each profile bounds pool size, connection acquisition,
and statement timeouts. A CDC profile names its source profile, `pgoutput` slot and publication,
destination profile and table, optional snapshot query, maximum changes and window duration,
maximum lag, and `warn` or `fail` lag policy.

Operators install
[`001_data_plane.sql`](../../connectors/data-plane/provider/migrations/postgres/001_data_plane.sql)
in both source and destination databases. The migration creates load receipts and staging, fencing,
CDC window, and retention-gap records; the provider checks for those tables and does not install
them implicitly. Operators also create and maintain the PostgreSQL publication and logical
replication slot with `wal_level=logical` and the `pgoutput` plugin. The provider peeks a bounded
window and advances the slot only after the durable destination receipt is verified at checkpoint.
The delivery guarantee is at-least-once across the source slot and destination database; the
destination receipt makes a retry after a Host restart idempotent, but there is no distributed
exactly-once transaction.

CDC JSON metadata adds `lagMs`, `lagBytes`, `changeCount`, and optional `emptyWindowOutcome`.
Missing numeric metadata deserializes as zero and the optional outcome is omitted when absent. The
empty-window policy and retention policy are explicit request values. `Fail`, `SkipWithRecord`, and
`ReseedFromSnapshot` retention behavior is covered against real PostgreSQL 17. Testcontainers tests
run only when `FLEKTOR_TEST_SERVICES=1` and Docker is available; otherwise they print an explicit
skip. The fuzz target `pgoutput_decoder` is under `fuzz/` and uses a generated valid transaction
seed. Successful reads record `flektor_data_plane_cdc_lag_seconds` and
`flektor_data_plane_cdc_lag_bytes` histograms without labels. Their names, units, alert metadata, and
zero-label cardinality are registered in `engine/host-api/src/telemetry/catalog.rs` and the generated
`contracts/1.0.0/fixtures/observability-snapshot.json`.

`QUALITY` is implemented by `JsonSchemaDataPlaneQualityPort` in `provider/src/quality.rs`. It accepts
inline rows or a bounded `snapshot_json` artifact, compiles the shared JSON Schema profile, and
accepts either an inline schema or a digest-pinned `SchemaRef` resolved by the Host. It verifies
artifact size and digest, enforces the provider row/byte ceilings and a 4 MiB inline-source limit,
and writes the result through the Host-injected `ArtifactStorePort`. When quarantine is requested,
the output contains only valid rows and invalid rows are written to a separate scoped artifact; the
quarantine profile and key are hashed into its deterministic idempotency identity. The report digest
records row indexes and schema violations, not row contents. Cancellation, deadlines, typed errors,
and generic diagnostics are preserved.

## First-party release package

The private Cargo package `flektor-connector-data-plane-provider` builds `flektor-data-plane-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `data-plane-postgres`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
