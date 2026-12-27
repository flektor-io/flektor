# Data handling by runtime profile

This guide records storage, retention, redaction, and terminal cleanup behavior visible in the
current source. It is operational product documentation, not legal advice. It does not claim
compliance with a privacy law or define controller/processor responsibilities. PostgreSQL is the
only durable execution backend in Flektor 0.1.0; Redis, Kafka, and S3 integrations have separate data
and retention boundaries.

## Retention policy

`engine/host-api/src/domain/state/snapshot/retention.rs::RetentionPolicy` has optional windows for results,
journals, snapshots, idempotency, metadata, and shared state. Every window is `None` by default.
The windows create retention marks; they are not a general-purpose deletion scheduler. A result can
become unavailable after its configured window, and a journal can be compacted explicitly below a
safe point. Full execution purge is a separate operation. Shared state does not have a general TTL
sweeper.

On PostgreSQL, processed rows of three tables outlive their use: acknowledged flow-control releases, indexed
visibility updates, and terminal durable activations. `PostgresProcessedRowSweeper` removes them in bounded
batches once they are older than a configured age (at least five minutes). Register `PostgresProcessedRowSweeper::resource(period)`
with `HostBuilder::resource` to run it periodically; nothing runs it by default. See
[Processed-row sweep](#processed-row-sweep) for eligibility, capacity, and counters.

## PostgreSQL storage and purge scopes

Replay returns a full view for every transition, but the journal does not store one for each. An event
row holds either the complete event or the event without its view plus a patch against the view of the
previous event. A new event is complete when the patches since the last complete one would add up to more
text than its view, or when the previous revision is not the last stored one. The owning rules are in
`hosting/src/storage_postgres_implementation/journal.rs`. The current view is a separate copy in
`flektor_executions`, and every commit rewrites it.

The footprint depends on the node count, payload size, compressibility, and how much of the view each
transition changes. One execution with a 64 KiB variable that does not compress, on PostgreSQL 11:

| Commit | Event stored | Current view stored | WAL of the commit |
| --- | --- | --- | --- |
| Adds 100 bytes (patched event) | 0.5 KB | 70 KB | 78 KB |
| Rewrites the 64 KiB variable (complete event) | 70 KB | 70 KB | 152 KB |

After 100 more commits of 100 bytes, `flektor_execution_events` took 287 KB of table and 33 KB of
indexes, and `flektor_executions` took 8.1 MB of table and 107 KB of indexes for that single execution,
before vacuum reclaimed the old row versions. Do not apply a fixed compression or patch factor to these
numbers. Measure representative executions, and budget each of these separately:

- journal rows: `pg_column_size(event_json)`, and `patched_bytes`, which is zero for a complete event;
- current rows: `pg_column_size(view_json)`, plus the dead versions that wait for vacuum;
- tables and indexes: `pg_table_size` and `pg_indexes_size`. Deleting rows lets PostgreSQL reuse their
  space and does not by itself return it to the file system;
- WAL: the difference of `pg_current_wal_lsn()` over a representative period;
- backups: the retained base backups plus the WAL kept for the recovery window. Purge and the sweep do
  not remove rows from a backup.

`a_small_update_is_stored_as_a_patch_and_a_rewrite_as_a_complete_event` in
`hosting/tests/postgres/postgres_journal_patches.rs` produces the table above; run it with `--nocapture`.

Purge scopes of `PostgresStorage` (`hosting/src/storage_postgres_implementation/execution.rs`):

| Scope | Removes | Keeps |
| --- | --- | --- |
| `JournalOnly` | Journal events of the execution. | The final view, results, receipts. It still runs when an outbox or flow-control obligation is pending. |
| `ResultAndJournal` | Journal events, external-execution receipts, and the node outputs, variables, event, context, and state of the stored view. | The execution row with its identity and status. |
| `Everything` | Everything above plus control and migration receipts. | Nothing of the execution, except while an obligation is pending. |

`ResultAndJournal` and `Everything` retain an execution (and report why) while it has unpublished event jobs or
unacknowledged flow-control releases, so purge after the outbox and release recovery have drained. Because the
journal is the largest part of a long execution, a `JournalOnly` window recovers most of its bytes. Run purge on a
window by setting the `RetentionPolicy` windows above and the terminal retention window of the Host, then call
`PostgresProcessedRowSweeper` for the processed rows that purge does not touch.

## Processed-row sweep

Purge scopes remove the data of an execution that you select. The sweep removes, for all executions, rows
that were already consumed and that purge does not touch. A row is eligible when its processing time is at
least the configured age in the past:

| Table | Eligible rows | Processing time |
| --- | --- | --- |
| `flektor_flow_control_releases` | Acknowledged releases. | `acknowledged_at` |
| `flektor_visibility_index_updates` | Indexed, without a lease, at or below `indexed_through` of their scope. | `indexed_at` |
| `flektor_durable_activations` | State `semantic_committed`. | `semantic_committed_at` |

The last two tables belong to the optional visibility and cluster modules; the sweep skips a table whose
module is not installed. A row that another transaction has locked is skipped until a later sweep.

### Capacity

One sweep removes at most one batch of `b` rows per table (up to 1,000), and one resource runs one sweep
at a time. A sweep that overruns its period `t` skips the missed ticks. So one resource removes at most
`b / t` rows per second from each table. When rows become eligible at `r` rows per second and nothing else
deletes them, a table grows by at least `r - b / t` rows per second once `r` is above that limit. At
`r = 25`, `b = 1000`, and `t = 60 s` that is at least 30,000 rows per hour. Skipped locks and failed sweeps
lower the real rate. To compare `r` with `b / t`, watch `flektor_processed_rows_swept_total` and the oldest
eligible age. With a five-minute age, run this query, and drop the branch of a module that is not installed:

```sql
SELECT 'flow_control_releases' AS table_name, count(*) AS eligible_rows,
       now() - min(acknowledged_at) AS oldest_eligible_age
FROM flektor_flow_control_releases
WHERE acknowledged_at <= now() - interval '5 minutes'
UNION ALL
SELECT 'visibility_updates', count(*), now() - min(pending.indexed_at)
FROM flektor_visibility_index_updates AS pending
JOIN flektor_visibility_scopes AS scopes USING (organization_id, project_id, environment)
WHERE pending.indexed_at <= now() - interval '5 minutes'
  AND pending.sequence <= scopes.indexed_through AND pending.lease_expires_at IS NULL
UNION ALL
SELECT 'durable_activations', count(*), now() - min(semantic_committed_at)
FROM flektor_durable_activations
WHERE state = 'semantic_committed' AND semantic_committed_at <= now() - interval '5 minutes';
```

An oldest age that keeps rising above the configured age plus one period means that the sweep is behind.

### Counters

`PostgresProcessedRowSweepResource::totals` and `flektor_processed_rows_swept_total` count each table
delete that PostgreSQL acknowledged, once, including the deletes of a sweep that failed on a later table.
`failed_sweeps` and `flektor_processed_row_sweep_failures_total` count the failed sweeps. A retry sees only
the rows that remain, so it does not count a row again. If the acknowledgment of a delete is lost, its rows
can be gone and not counted: compare the tables with the counters after a failed sweep. The counters start
at zero with each resource, and a caller of `PostgresProcessedRowSweeper::sweep` does not change them.

## Redaction

The workflow redactor masks configured sensitive field names and paths, including default
credential names, `workflow.sensitive_data`, secret-reference keys, and fields marked `redacted` in
human-task forms. The owning rules are `engine/runtime/src/policy/redaction.rs::sensitive_field_names`
and `engine/runtime/src/policy/redaction.rs::sensitive_paths`; `redact_for_log`, `redact_for_api`,
and `redact_for_persistence` apply those rules at specific boundaries. Durable-control JSON uses
`engine/host-api/src/durable_types.rs::redact_json`. These controls are boundary-specific: they are not
encryption at rest and do not guarantee that every arbitrary input is redacted.

## Stateless profile

Stateless Hosts keep execution-owned state in volatile stores. A terminal result is delivered to an
active reservation or discarded if nobody is waiting. The terminal execution remains queryable in
memory for up to five minutes and at most 256 terminal executions by default, then
`hosting/src/embedded_host/terminal_cleanup.rs::run` removes it; capacity pressure evicts the oldest
retained terminal record. A process restart loses active and retained execution state, and there is
no durable replay history. Cleanup retries are bounded; if they are exhausted, the Host keeps the
pending purge visible and blocks new starts until cleanup succeeds or the Host is restarted. The
retention count does not bound the size of each record or the number of concurrently active
workflows.

| Data | Storage and default lifetime | Redaction and deletion boundary |
|---|---|---|
| Inputs and context | Volatile execution view; terminal records are retained for at most five minutes and 256 terminal executions by default. | Failed-attempt inputs are captured by default after workflow redaction; typed workflow and node trace policies can select and mask succeeded or failed attempt inputs. Host observability can disable default failed-attempt capture. Terminal cleanup removes the view. See `engine/host-api/src/domain/state/snapshot/durable.rs::ExecutionView` and `engine/runtime/src/local/volatile_cleanup.rs::cleanup_execution`. |
| Outputs and result | Node outputs and terminal values remain in the in-memory view during the terminal retention window. | Completion payloads use `engine/runtime/src/engine/completion/policy.rs::redact_completion_payload`; terminal cleanup removes the view. |
| Traces | Stored with the volatile execution view during the terminal retention window. | API projections apply workflow redaction before node masks and field projection. Captured attempt inputs and final outputs share a 256 KiB trace budget; node policies receive priority over workflow-level `all`, and complete values that do not fit are omitted. See `engine/runtime/src/policy/redaction.rs::redact_for_api` and [feature 22](../features/22-observability-and-debugging.md). |
| Snapshots | Current view and node state are volatile; the terminal retention window bounds completed records by time and count. | Removed with the execution view. |
| Journal | Transition events are volatile and removed with the execution. | `PurgeReport` describes retained obligations without returning payloads. See `engine/host-api/src/ports/execution/queue.rs::PurgeReport`. |
| Idempotency | Start keys and their execution association are process-local. | Removed with the volatile execution purge. |
| Control receipts | Any in-memory receipt state is process-local. | Lifetime follows the composed receipt adapter and Host lifecycle. |
| Shared state | Workflow, namespace, and entity scopes are separate from an execution and may outlive it in the Host. | Terminal execution cleanup leaves shared scopes alone; the state adapter does not blanket-redact arbitrary values. See `engine/host-api/src/ports/state.rs::StateStorePort`. |
| Business audit | No durable audit history is composed by default. An explicitly composed in-memory audit store is volatile. | The audit contract rejects declared sensitive attributes; execution cleanup does not delete independently stored audit events. |
| Event ingress | Stateless mode does not imply a durable inbox. | Execution cleanup does not govern an independently configured source queue. |

## PostgreSQL durable-production profile

PostgreSQL stores execution and workflow state until explicit purge or other adapter-specific
retention actions. Default `RetentionPolicy` windows are unset; configured marks do not automatically
delete every row. Migration and service requirements are documented in
[feature 15](../features/15-persistence-and-storage.md).

| Data | Storage and default lifetime | Redaction and deletion boundary |
|---|---|---|
| Inputs and context | Serialized execution view and workflow definition in PostgreSQL; retained until an explicit purge by default. | Runtime redaction must run before the adapter receives a view. Durable-control JSON has its own redaction path. See `hosting/src/storage_postgres_implementation/execution.rs::start` and `engine/host-api/src/durable_types.rs::redact_json`. |
| Outputs and result | Node state is stored in the execution view. A result retention mark changes availability; it is not a row-deletion schedule. | Completion payloads use `engine/runtime/src/engine/completion/policy.rs::redact_completion_payload`. Execution purge removes eligible execution-owned rows. |
| Traces | Timeline and trace values are part of the persisted execution view. | API and persistence projections redact only where their call sites apply the workflow plan. See `engine/runtime/src/policy/redaction.rs::redact_for_api`. |
| Snapshots | Current view and transition snapshots are persisted with the execution and journal. | Explicit purge removes execution-owned snapshots and dependent rows when no guard blocks it. See `hosting/src/storage_postgres_implementation/execution.rs::purge_execution`. |
| Journal | `flektor_execution_events` stores transition events; there is no default age-based expiry. | `PostgresStorage::compact_journal` removes only a prefix below an authorized safe point; full purge is explicit. See `hosting/src/storage_postgres_implementation/execution.rs::compact_journal`. |
| Idempotency | Durable start and command receipts preserve retry identity across Host restarts. | Retention and deletion follow the owning receipt operation and execution purge; fingerprints and keys are not payload-redaction targets. |
| Control receipts | PostgreSQL stores scoped receipts and claims independently from workflow retention marks. | Claims use leases and fencing; receipt cleanup follows the adapter's bounded receipt policy. See `hosting/src/storage_postgres_implementation/execution.rs::claim_scoped_control_receipt`. |
| Shared state | `PostgresStateStore` keeps scoped state independently from execution snapshots. | Retention policy gates access but does not create a general TTL sweeper. See `hosting/src/storage_postgres_implementation/state.rs::PostgresStateStore`. |
| Business audit | Flektor does not compose a durable business-audit store by default. Explicit audit providers own their data. | Audit schema validation and the append-only contract define their separate boundaries. |
| Event ingress | PostgreSQL stores durable event ingress receipts and wake obligations; the caller supplies expiry. Expiry clears delivery eligibility and is separate from row deletion. | The ingress writer does not apply the whole workflow redaction policy to arbitrary source payloads. See `hosting/src/storage_postgres_implementation/ingress.rs::persist_event_ingress_pg` and `hosting/src/storage_postgres_implementation/ingress.rs::expire_event_ingress_pg`. |

A full purge is limited to terminal executions and can be rejected when an archive or outstanding
obligation requires the record. It does not erase shared state, separately stored audit events,
external provider effects, backups, or archived object bytes. Database and backup access controls,
cryptographic key handling, and external deletion workflows belong to the deployment.

### Database recovery and archive restore

Recovering the database from a backup brings back executions as of the recovery point, including in-flight
ones, and needs the [restore barrier reconciliation](runbooks.md#durable-dependency-restore-and-failover)
before Hosts resume. Restoring an archive records a terminal
marker and does not recreate an active execution; see [archive retention](archive-retention.md). Neither
replaces the other.

## Sources and evidence

The source paths above own the summarized behavior. Service-backed PostgreSQL tests require an
available database and are run only when `FLEKTOR_TEST_SERVICES=1` is set. A skipped test is not
recorded as recovery evidence. The documentation tests check that the cited Rust symbols exist and
that both runtime profiles, the data classes, and the stated limits remain present.

S3 archive export is a separate opt-in integration requiring PostgreSQL and S3. It writes a
manifest and preserves already-persisted event bytes; it does not add a new redaction pass or purge
the PostgreSQL execution. Object-store retention and access policy remain deployment decisions.
