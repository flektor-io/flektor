# RFC 0008: PostgreSQL modules without an SDK feature

- **Status:** Draft
- **Target:** 0.1.3
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Summary

Make every optional schema module add a usable feature when it is selected.

## Current state

`HostStorageModule::is_connected` is true for `core`, `state`, `timers`, `cluster`, `events`,
`registry`, `promises`, and `schedules`. The other ten only create tables. See
[schema modules](../../hosting/postgres.md#schema-modules).

## Common definition of done

For each module: the Host registers its ports and background tasks in
`configured_durability_adapters`; control protocol operations exist with authorization and audit;
both SDKs expose them; `flektor-server` accepts the module; `is_connected` returns true; the status
inventory changes from planned; and service and end-to-end tests pass. A module that is not selected
returns a typed error that names it.

## Modules

| Module | Existing storage code | Ports to compose | Missing for SDK users |
| --- | --- | --- | --- |
| `human-tasks` | `PostgresHumanTaskStore` | `human_tasks` | Operators to await a task; list, complete, reject, cancel operations; deadline expiry task |
| `locks` | `PostgresLockPort` | `lock` | Acquire and release operators with fencing; wait cancellation |
| `queues` | `PostgresVQueue` | virtual queue | Enqueue, next, transition, stats, pause operations; consumer API |
| `entities` | `PostgresEntityStore`, `PostgresEntityInbox`, `PostgresEntityCommandOutbox` | `entity_store`, `entity_inbox`, `entity_command_outbox`, `entity_invocation` | Handler registration in both SDKs, inbox dispatcher, outbox relay |
| `visibility` | `PostgresVisibilityIndexer`, `PostgresVisibilityQuery` | visibility query | Attribute schema registration, search API, per-scope enablement, `WorkflowRead` authorization |
| `retention` | `PostgresArchiveStore` | retention and holds | Policy and hold operations, purge; archive needs [RFC 0005](0005-s3-object-storage.md) and [RFC 0007](0007-business-audit.md) |
| `batch` | `PostgresBatchPreviewStore`, `PostgresBatchLedgerStore` | `batch_recovery_preview`, `batch_recovery_ledger` | Preview, start, pause, resume operations; recovery dispatcher |
| `deployments` | `PostgresDeploymentRegistry` | `deployment_registry` | Build registration, state changes, placement; worker build identity in both SDKs |
| `artifacts` | `PostgresBlobReferenceRegistry` | See RFC 0005 | Needs an object store |
| `quarantine` | `PostgresQuarantineStore` | quarantine | List and reprocess operations, expiry task |

Each row is a separate delivery. An implementation plan must first audit the runtime operators of
each module, which this RFC does not cover.

## Proposed order

1. `quarantine` and `artifacts`, first, because Kafka ingress and S3 need them.
2. `human-tasks`, `locks`, `visibility`.
3. `retention`, `batch`, `deployments`.
4. `queues`, `entities`, which add programming models and are the largest.

## Compatibility

Selecting a module already creates its tables, so databases that have them need no migration to
connect the feature. Any new column or table follows the rules for additive schema files.

## Open questions

- All modules ship in 0.1.3. `queues` and `entities` carry the most schedule risk. If they are not
  ready, the owner decides whether the release waits.
