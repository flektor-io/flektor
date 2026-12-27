# RFC STORAGE-01 · Remove and merge redundant PostgreSQL tables

**Implemented · P1 · Host PostgreSQL storage owners**

## Context and problem

The PostgreSQL adapter creates 83 tables: 82 from its 52 migrations and
`flektor_schema_migrations` from the migrator. Ten of them can go without losing a capability.
Seven store command receipts with almost the same columns, two belong to an outbox that no
production code reads or writes, and one holds optional columns of another table.

No production database exists. The migrations ran only in disposable Docker environments, so this
work needs no data conversion.

## Starting point and prerequisites

**First task** — Compare the read and write paths of the seven receipt tables.

No other RFC is required. The sources are the [migrations](../../hosting/src/migrations/) and the
[PostgreSQL stores](../../hosting/src/storage_postgres_implementation/).

## Proposed work

The result is 74 tables: 83, minus the ten below, plus `flektor_command_receipts`.

### 1. One table for command receipts

Replace these seven tables with `flektor_command_receipts`:

| Current table | Key after the product scope |
| --- | --- |
| `flektor_workflow_schedule_receipts` | command |
| `flektor_rollout_command_receipts` | command |
| `flektor_build_state_command_receipts` | command |
| `flektor_scope_retention_policy_receipts` | command |
| `flektor_retention_hold_receipts` | command |
| `flektor_archive_purge_receipts` | execution, run, command |
| `flektor_archive_restore_receipts` | execution, run, command |

The new primary key is the product scope, `kind`, `target_key`, and `command_id`:

- `kind` names the command family. A command ID is unique only inside its family today, so two
  families may use the same ID. A closed Rust enum owns the values and a `CHECK` lists them.
- `target_key` holds an unambiguous encoding of the execution and run for purge and restore. It is
  an empty string for the other kinds.
- `fingerprint`, `receipt_json`, and `created_at` keep their current meaning.

One module owns the read, the insert, and the fingerprint comparison. Each store keeps its typed
receipt and its conflict error. The first task must confirm that `schedule_id`, `deployment_name`,
and `revision` can be read from the receipt document or are not read at all. A column that a query
needs moves to `target_key` or blocks the merge of that table.

Organization removal deletes schedule receipts today. It must delete only the `kind` values that it
deletes now.

### 2. Remove the old execution outbox

Delete `flektor_execution_outbox` and `flektor_execution_outbox_reconciliation_log`, with their
cleanup function and sequence. Remove their names from the privilege check, the
[telemetry catalog](../../engine/host-api/src/telemetry/catalog.rs), the
[runbooks](../operations/runbooks.md), and the tests that exist only for them.
`flektor_internal_job_outbox` is the outbox in use and does not change.

### 3. Fold the workflow version lifecycle

Move `disabled_reason`, `disabled_actor`, and `disabled_at` from
`flektor_workflow_registry_version_lifecycle` to nullable columns of `flektor_workflow_registry`. A
`CHECK` requires all three or none. The registered artifact in `record_json` stays immutable.

### Tables that stay separate

- The job, entity, blob, and promise outboxes, and the flow control releases, have different
  payloads, leases, and retention.
- Fence counters outlive the claims that they protect.
- Revisions of state keys must survive the deletion of the entry.
- `flektor_scoped_control_receipts` has claims and leases, and the execution commit writes it.

## Delivery

Add the change as one last migration on the current chain. That gives
[STORAGE-03](RFC-STORAGE-03-clean-baseline.md) an exact schema to compare with. The migration is
temporary and disappears with the chain, so it does not copy rows. It must fail if a table that it
drops contains data.

## Acceptance criteria

- A new database has 74 tables, and no source, test, or document names a removed table except the
  migration history and this series.
- For each receipt kind, tests cover the first command, an identical retry, a retry with another
  fingerprint, two concurrent commands with one ID, and the same ID in two kinds and two scopes.
- Purge and restore tests use one command ID for two executions.
- Disabling, enabling, listing, and starting a workflow version behave as before.
- Error codes, serialized receipts, and public Rust types do not change.

## Scope and rollback

This RFC changes no port and no capability. Revert the commit and recreate the development database to
go back. If one receipt family needs its own columns, keep that table and record the new total.

## Verification and handoff

Run `bash ./scripts/check.sh fast flektor-host`, the PostgreSQL service tests with a positive test
count, and the `api` suite. Run `bash ./scripts/check.sh docs` for the documents. Follow the
[repository instructions](../../AGENTS.md). Record the revision, commands, results, and open risks
here. Next: [STORAGE-02](RFC-STORAGE-02-schema-modules.md) ·
[Series index](RFC-product-roadmap.md) · Source review `4e4b80f`.

## Implementation record

**Receipt comparison.** The seven stores read a receipt by its key and use only `fingerprint` and
`receipt_json`. No query read the `schedule_id`, `deployment_name`, or `revision` columns. The
documents still hold the schedule ID, the deployment, and the policy revision. No query used the
index on the age of schedule receipts, so the new table does not have it. All seven tables merged.

**Receipts.** `command_receipts.rs` owns the key, the lock, the read, the comparison, and the insert.
`target_key` prefixes the execution ID and the run ID with their lengths, so two executions never
share a key.

A command now locks its ID before it reads the receipt. The schedule and build state commands
already did this. For the other kinds, one of two identical concurrent commands could fail with a
storage or revision error. It now waits and returns the stored receipt. Error codes, stored
documents, and public Rust types did not change.

**Outbox.** The two tables, the function, and the sequence are gone. The `execution` value of the
backlog metric stays in the Rust API because it is a public type. The backlog measurement expected
rows of the removed table that production code had stopped counting, so it could not pass. It now
measures the job outbox.

**Workflow versions.** The three columns are in `flektor_workflow_registry`, and
`flektor_workflow_registry_disabled_check` requires all or none.

**Migration.** `0053_consolidate_tables.sql` locks each table that it drops and stops when one has a
row. A development database with such rows must be recreated. The migrator reports only that the
migration failed; the PostgreSQL log names the table.

| Field | Record |
| --- | --- |
| Tables | 83 before and 74 after, in a new database and in one migrated from version 52 |
| Tests | Five new PostgreSQL tests cover the seven receipt kinds, purge and restore of two executions with one command ID, organization removal, the workflow version states, and the refusal for each dropped table |
| Checks | On `1767db0e5` with this change, macOS arm64: static, package, docs, and API checks passed; 6,994 Rust tests, 124 PostgreSQL service tests, 7 playground tests, and 22 cluster tests passed |
| Rollback | Revert the commit and recreate the database. Version 52 does not start on version 53 |
| Open risks | The `msrv` suite and CI have not run on this change |
