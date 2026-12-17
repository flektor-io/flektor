# Archive retention operations

## Configure a provider

For a production archive, compose `S3ArchiveExporter` with PostgreSQL and an S3-compatible artifact
store configured for server-side AES-256 encryption. The exporter requires an `AuthorizationPort`
and a durable `AuditStorePort`. Register it as a Host resource when its lifecycle should be managed
with the Host. Flektor 1.0 does not include a local SQLite archive provider.

Archive export is disabled by default. Configure the bounded `retention.archive.*` policy and
`ArchiveOptions` explicitly. Keep the export verification window shorter than the period in which
an operator expects to request a purge.

## Query and read archived history

The authenticated ControlService exposes `QueryArchive`, `GetArchivedExecution`, and
`RestoreArchive`. REST routes are `POST /control/v1/archive/query`,
`POST /control/v1/archive/execution/get`, and `POST /control/v1/archive/restore`; gRPC and Connect
JSON use the corresponding ControlService RPC names. Each request includes the organization,
project, and environment scope. The Host verifies the control identity before dispatch, and the
archive provider authorizes the principal against that scope. Use `WorkflowRead` for query/detail
and `WorkflowControl` for restore.

`QueryArchive` supports workflow, archive-time range, terminal status, and archive ID filters. The
page size is at most 100; reuse the returned opaque cursor with the same scope and filters. Results
include `source=archive`, archive time, and age. `GetArchivedExecution` returns the verified
manifest and redacted historical events, subject to a 16 MiB total object limit. Archive reads verify
the manifest and each object digest and hold a bounded read lease so purge cannot race the read.
These methods do not read active execution tables or add archived rows to live visibility.

## Set and release a hold

The explicitly composed exporter exposes `set_retention_hold`. Pass the scope, optional execution,
command ID, hold state, and a reason when setting a hold. Use a principal authorized for
`retention.hold`. A hold has a durable receipt and required audit record; reuse the same command ID
when retrying the same operation. A scope-wide hold blocks purge for every archived execution in
that scope. By the owner's 2026-10-27 decision, archived objects are retained indefinitely in v1;
there is no expiration or permanent-deletion API. Do not configure object-store lifecycle rules to
expire Flektor archive objects. The hold protects against active-data purge.

## Check blockers and purge active data

Call `purge_blockers` before `purge` to inspect typed blockers. Purge requires `WorkflowControl`, a
current manifest/object verification within the configured window, and no blockers. The blocker
set includes unconfirmed outbox work, required activation or receipt, live references, pending
replay, an active read lease, and a retention hold. Fix the underlying condition before retrying;
`PURGE_BLOCKED` is retryable and returns the blocker types.

Supply a stable command ID to `purge`. The database transaction records the receipt, marks the
archive purged, and removes only its active execution data. It keeps the archive manifest and
artifact objects available for historical reads. A repeated command recovers the prior receipt.
Corrupt, missing, unredacted, or engine-incompatible archives are rejected before active data is
removed; retain the active copy and repair or re-export the archive before retrying.

## Restore terminal history

`RestoreArchive` verifies compatibility, scope, manifest integrity, and object digests before
recording an idempotent restore receipt and a terminal restored marker. It does not recreate an
active execution, replay events, or run effects. The archived detail remains available through the
historical API and reports `restoredAt`.

The reader and purger currently require manifest version 1, redaction attestation version 1, and an
exact match with the engine-semantics version. Legacy manifests without a redaction attestation and
archives from another engine-semantics version return `ARCHIVE_INCOMPATIBLE`; there is no in-place
migration path. The current active copy remains available when compatibility validation rejects a
purge.

## Audit and metrics

Purge, restore, and hold operations require a durable audit store. Audit records use the verified
principal, scoped resource, operation result, and command ID; they do not include archived event
payloads or object keys. Monitor the fixed-cardinality counters `flektor_archive_purges_total`,
`flektor_archive_purge_blockers_total`, and `flektor_archive_restores_total`. Their labels are
limited to operation outcome or the typed blocker name.

Source and test evidence is in `engine/core/src/application/archive.rs`,
`engine/core/src/application/archive_reader.rs`, `hosting/src/archive_control.rs`, and
`hosting/tests/local_archive.rs`. PostgreSQL service tests live in
`infrastructure/storage/postgres/tests/postgres_archive.rs`; they require the configured test
services to run and must not be treated as executed when they are skipped.
