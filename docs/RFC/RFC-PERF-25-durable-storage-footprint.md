# RFC PERF-25: Durable PostgreSQL storage per execution

**Status:** Proposed 2026-12-14. WP1 is partly measured (2026-12-16): the B39 workflow on a durable PostgreSQL
Host, one execution per cell
([record](../analysis/measurements/2026-12-16-perf-25-wp1-b39-bytes-per-execution.md)). The journal stores
28 times the final view at 41 transitions and about 70 times at 121, which is the WP2 sizing evidence for
that shape, and `definition_json` is under 0.5% of an execution (WP6 not material for it). Three repetitions at 40 and 160 nodes agree within 2% (addendum of the record). The specified
`postgres_measurements.rs` lane, the other shapes, repetitions, and per-index sizes are not done. WP4's sweep is
implemented as an opt-in `PostgresProcessedRowSweeper` operation (migration 51, tests on a real PostgreSQL);
`PostgresProcessedRowSweeper::resource(period)` is the opt-in Host task (register it with `HostBuilder::resource`). WP5's guidance is written for the B39 shape; WP3 is measured and not adopted (the [field-share record](../analysis/measurements/2026-12-16-perf-25-wp3-view-field-share.md): 8.4% of the journal, about 4 to 5% of an execution's bytes).

**Priority:** **P2.** It applies to durable Hosts with PostgreSQL. [DUR-04](RFC-DUR-04-execution-outbox-lifecycle.md)
comes first: until it lands, purge and archive cannot remove executions whose transitions emitted
jobs, so retention work here has no effect on those executions.

**Owners:** `hosting/src/storage_postgres_implementation` (execution, visibility, activation,
flow-control release, and measurement code), `engine/host-api` (`ExecutionView` and `TimelineEntry`
serialization, for WP3 only), `hosting/src/embedded_host` (sweep scheduling), `docs/operations`.

**Source analysis:** [Telemetry and storage volume review](../analysis/telemetry-and-storage-volume.md),
part B.

**Code baseline:** `7d37d12baf0d69ba43765d47139f5bb377af3466` (2026-12-14). Recheck symbols before
editing.

**Dependencies:** [DUR-04](RFC-DUR-04-execution-outbox-lifecycle.md);
[PERF-02](RFC-PERF-02-durable-history-and-commit.md) decided exclusion 1 and
[PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md) WP5, which own the journal format;
[PERF-09](RFC-PERF-09-persisted-payload-ownership.md) for the view's JSON shape;
[feature 24](../features/24-versioning-compatibility-and-contracts.md) for WP3.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), PERF-02, PERF-18, and
the review's part B. Migrations are forward-only and checksummed. Fencing, lease ordering,
idempotent acknowledgement, at-least-once delivery, and retention holds must not change. PostgreSQL
tests need Docker; report explicitly if it is unavailable. WP1 is measurement only and every later
work package is accepted or rejected against its numbers.

## Summary

Each durable transition writes the full execution view twice: once over `flektor_executions.view_json`
and once as the `after` view of a new `flektor_execution_events` row. Stored journal bytes therefore
grow with the square of the history for executions whose view grows. Several tables keep rows after
they have done their job: acknowledged flow-control releases, indexed visibility updates, and terminal
worker activations; two of them have no foreign key to the execution and survive its purge. Retention
windows are unset by default. This RFC measures bytes per execution by table, supplies the sizing
evidence that PERF-18 WP5 requires before the journal format changes, removes rows that no reader
needs, and documents the retention choices an operator must make. It does not change the journal
format.

## Evidence (verified in source, 2026-12-14)

1. `commit_delta` ([`execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs))
   builds `ExecutionEvent { before: None, after: Arc::new(view.clone()), .. }` and appends it. The view
   is serialized whole, including `event` (the start input), `context`, `config`, `variables`, `state`,
   `timeline`, and `nodes`; the definition is `serde(skip)` and lives only in `definition_json`.
2. `ExecutionView::serialize` ([`durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs))
   copies `state` and inserts `state.statuses`, a map of every node's status that `nodes` already holds.
3. `TimelineEntry` always serializes `scheduling_batch_index`, `terminal_status`, `error_message`,
   `matched_trigger_rule_index`, and `matched_trigger`, also when they hold default values. None of
   the five has `serde(default)`, so a reader built before a change that omits them cannot read a row
   written after it.
4. `flektor_flow_control_releases` ([migration 0022](../../hosting/src/migrations/0022_flow_control_release_outbox.sql))
   has no foreign key and no `DELETE` anywhere in the tree. `ack_flow_control_release` sets
   `acknowledged_at = COALESCE(acknowledged_at, now())` and requires one affected row, so a repeated
   acknowledgement succeeds; [`postgres_flow_control_releases.rs`](../../hosting/tests/postgres/postgres_flow_control_releases.rs)
   tests that. Two callers acknowledge ([`commit.rs`](../../engine/runtime/src/engine/commit.rs)): the
   inline release after a commit ignores an acknowledgement error apart from a metric, and recovery
   acknowledges with `?` after releasing a row it claimed. `claim_flow_control_releases` claims only
   rows with `acknowledged_at IS NULL` whose lease is unset or expired.
5. `PostgresVisibilityIndexer::apply` ([`visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs))
   marks processed rows with `indexed_at` and keeps them. Rows are written only for scopes with
   visibility enabled and cascade with the execution row.
6. `flektor_durable_activations` ([migration 0002](../../hosting/src/migrations/0002_durable_activations.sql))
   has no foreign key. `PostgresDurableActivationStore::purge_terminal` exists, but outside tests no
   code calls it.
7. `RetentionPolicy::default()` leaves every window unset and archive disabled;
   [data handling](../operations/data-handling.md) states that configuring a window is not a general
   automatic deleter. Purge runs on archive and offboarding commands and in the stateless terminal
   monitor.
8. PERF-18 WP1 measured, for a one-entry delta with no node outputs, about 2.1 KB of stored event bytes
   and 6.0 KB of WAL per transition, dominated by fixed overhead. The `storage_growth` lane, recorded
   in the [telemetry and storage volume baseline](../analysis/measurements/2026-12-14-telemetry-storage-volume-baseline.md),
   adds one variable per transition to a synthetic view, one run on a dirty tree. With 2 KiB of
   incompressible content and 200 transitions, the final view stores 415 KB and the journal 42.0 MB
   (101 times); the view rewrites add 42.1 MB of dead tuple bytes to `flektor_executions`; WAL is
   91.2 MB. With compressible content the same shape stores 1.0 MB of journal and 0.75 MB of dead
   bytes. These figures show growth shape and the weight of compression, not bytes per real
   workflow, which WP1 measures.

## Goals and non-goals

Goals:

- Bytes per execution by table, index, and WAL for representative workflow shapes.
- Remove persisted bytes and rows that no reader needs, without changing guarantees.
- Give operators measured retention guidance.

Non-goals:

- Changing the journal event format: PERF-18 WP5 owns that behind an owner decision. This RFC
  supplies its sizing evidence (WP2).
- Turning retention or blob offload on by default.
- Replacing `definition_json` with a registry reference (WP6 only measures it).

## Decided exclusions

1. **`DELETE` in `ack_flow_control_release`.** It would turn the tested duplicate acknowledgement into
   `InvalidFencing`. WP4 removes acknowledged rows in a later sweep instead.
2. **A separate durable "swept" mark, or acknowledging a missing row as success.** `acknowledged_at`
   is already the durable mark the sweep reads. Treating a missing row as acknowledged would weaken
   the fencing that tells a caller it acknowledged something the store never had. WP4 keeps
   `ack_flow_control_release` unchanged and makes a late acknowledgement of a swept row impossible in
   normal operation through its age condition.
3. **Deleting visibility updates inside `apply`.** The apply transaction enforces lease, ordering, and
   fencing for the row; deleting there changes what a concurrent indexer with a stale lease observes.
   WP4 removes rows older than the scope's `indexed_through` in a separate sweep.
4. **Default retention windows.** Purging after a fixed window removes data operators may need for
   queries and replay; it stays an owner and deployment decision (WP5).
5. **A blob offload threshold as a general default.** It moves cost to object storage and adds
   latency and lifecycle work; WP1 measures where it pays before any guidance is written.

## Decided design

### WP1. Bytes per execution by table

**Partly measured 2026-12-16:** the `storage_growth` lane now covers 10 to 200 transitions, 256 B, 2 KiB, and 16 KiB payloads, both variants, with table, index, dead tuple, and WAL bytes ([record](../analysis/measurements/2026-12-16-perf-25-wp1-storage-growth-matrix.md)). A 1-to-8 and a 1-to-32 fan-out with a join are measured through a Host ([record](../analysis/measurements/2026-12-17-perf-25-wp1-fan-out-with-join.md)): 9.8 and 30.6 times the final view in the journal. Chains with waits and retries stay open because they need timers and a failing operator.

Extend [`postgres_measurements.rs`](../../hosting/tests/postgres/postgres_measurements.rs) with a
lane that runs complete executions through a durable Host for: a 10-node chain, a 40-node chain, a
160-node chain, a 1-to-32 fan-out with a join, a chain with 2 waits and 2 retries, and node outputs of
256 B, 2 KiB, and 16 KiB, each in an incompressible and a compressible variant as in the existing
`storage_growth` lane, plus outputs sampled from a real deployment where the owner can provide them.
Run each case at least three times and report the spread. Record per scenario:
`pg_total_relation_size` delta per table and per index (before and after `VACUUM`), dead tuples, rows
per table, `sum(pg_column_size(event_json))`,
final `pg_column_size(view_json)`, and WAL bytes. Record the session under
`docs/analysis/measurements/` and update the review's estimates with the measured values.

### WP2. Journal sizing evidence for PERF-18 WP5

From WP1, report the ratio of stored journal bytes to final view bytes against transition count and
output size, and the share of total bytes per execution held by `flektor_execution_events`. Write the
result into PERF-18 WP5's gate paragraph. PERF-18 WP5 starts only if the owner decides so with these
numbers. No code.

### WP3. View serialization without duplicated fields (decision required)

**Closed 2026-12-16: measured, not adopted.** The owner allowed the format change without backward compatibility if it really saves. Dropping `state.statuses` and the six default `TimelineEntry` fields saves 8.4% of the stored journal and 23% of the final view for the B39 40-node shape, about 4 to 5% of an execution's bytes; `state.statuses` alone is 0.25% of the view text. That does not justify changing a format read by expressions, replay, visibility, exports, fixtures, digests, and the TypeScript SDK. See the [record](../analysis/measurements/2026-12-16-perf-25-wp3-view-field-share.md).

Two candidates, each measured with WP1 and each a persisted-format change under feature 24:
(a) stop persisting `state.statuses`, rebuilding it from `nodes` on load for readers that expect it;
(b) skip default-valued `TimelineEntry` fields on serialization. Before either, inventory every reader
of `state.statuses` and of the timeline fields (expressions, replay, visibility rebuild, exports,
contract fixtures, the TypeScript SDK) and every canonical digest that covers the view. Implement a
candidate only if WP1 shows a measurable share and the owner accepts the format change.

Neither is a one-step change, because rows outlive the binary that wrote them and a rollback or a
mixed-version deployment puts an older reader in front of newer rows (evidence 3). Each candidate
ships in two releases:

1. **Read side.** Add `serde(default)` to the five `TimelineEntry` fields, or rebuild
   `state.statuses` from `nodes` when it is absent, and keep writing everything. Tests: a row written
   without the fields reads to the same value as a row written with defaults; canonical digests of a
   view are unchanged.
2. **Write side**, at least one release later and only once no supported version lacks step 1:
   stop writing the fields. Tests: a contract fixture written by the new version reads in the
   previous version (the release with step 1), and a fixture written by the previous version reads
   in the new one.

Rolling back step 2 restores the writes; rows written without the fields stay readable because the
rollback target has step 1. Rolling back past step 1 is not supported once step 2 has written rows,
and the release notes say so.

### WP4. Sweep processed rows

**Implemented 2026-12-16 (storage operation):** `PostgresProcessedRowSweeper::new(storage, batch, min_age)` rejects a
batch outside 1..=1000 and an age under 300 s (`MIN_PROCESSED_ROW_AGE`: recovery lease 30 s plus the
longest release call plus a margin). `sweep(now)` deletes at most `batch` rows per table with
`FOR UPDATE SKIP LOCKED`, outside every commit, acknowledgement, and index-apply transaction: acknowledged
flow-control releases, indexed visibility updates at or below `indexed_through` with no lease, and terminal
durable activations through `purge_terminal`. Migration 51 adds the two partial indexes the sweep scans.
`resource(period)` returns a `ResourceLifecycle` that sweeps every `period` (at least 1 s) and stops on quiesce or shutdown; a Host that does not register it deletes nothing. `PostgresProcessedRowSweepResource::totals()` returns the cumulative rows removed per table and the failed sweeps (`ProcessedRowSweepTotals`), and each sweep also emits the catalog counters `flektor_processed_rows_swept_total{table}` and `flektor_processed_row_sweep_failures_total` (`contracts/1.0.0/fixtures/observability-snapshot.json`, `docs/reference/metrics.md`).

Add one bounded Host housekeeping task, off by default and enabled per Host with a batch size and an
age, that deletes:

- `flektor_flow_control_releases` rows whose `acknowledged_at` is older than the age.
  `ack_flow_control_release` does not change. A second acknowledgement arrives only from a caller
  that already held the release before the first acknowledgement: the inline path right after its
  commit, or recovery between its claim and its acknowledgement (evidence 4). Recovery cannot claim
  an acknowledged row, so no new caller can obtain a swept row. The sweep's minimum age is therefore
  the recovery lease plus the longest release call (bounded by the flow-control call timeout) plus a
  margin, and configuration below that minimum is rejected. If a caller still acknowledges a swept row,
  it gets `InvalidFencing` as for any unknown row today: the inline path counts a metric, recovery
  reports one failed batch, and in both cases the release itself already took effect, because
  `release_execution_once` is idempotent and ran before the acknowledgement. Tests: an unknown
  release still returns `InvalidFencing`; a row acknowledged within the age survives a sweep; a sweep
  racing a recovery acknowledgement either keeps the row or leaves the recovery error counted, and no
  release is applied twice;
- `flektor_visibility_index_updates` rows with `indexed_at` set and a sequence at or below the
  scope's `indexed_through`, older than the age; a rebuild already reads the journal, so it does not
  depend on these rows (verify in the rebuild test);
- terminal `flektor_durable_activations` rows through the existing `purge_terminal`, which already
  refuses rows without a semantic commit.

Each statement uses `LIMIT` per batch and the partial indexes that exist or a new one recorded in the
migration. Tests: per table, a row inside the age or not yet processed survives; a processed row past
the age is deleted; the sweep never deletes under an active lease.

### WP5. Retention guidance

**Done 2026-12-16** for the B39 shape: [data handling](../operations/data-handling.md) has the bytes-per-execution table and the purge-scope table. Recovered bytes per scope after `VACUUM` and other shapes are not measured.

Using WP1's bytes per execution, add to [data handling](../operations/data-handling.md) a table of
expected bytes per execution by shape and payload size, the effect of `JournalOnly`, `ResultAndJournal`,
and `Everything` purge scopes, and the configuration needed to run purge on a window. Documentation
only.

### WP6. Definition bytes per execution (measure only)

From WP1, report `pg_column_size(definition_json)` per execution against total bytes per execution
for 10-, 40-, and 160-node definitions. If the share is material for short executions, write a
follow-up RFC for a content-addressed definition table; this RFC does not change the column.

## Validation

- WP1 numbers before WP3 and WP4 and after each.
- `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --features postgres --test postgres` for the
  affected suites, including flow-control releases, visibility, activation, archive, and conformance.
- `./scripts/check.sh affected flektor-host` and, for WP3, `./scripts/check.sh contracts` and `api`;
  `./scripts/check.sh docs` after WP5.

## Compatibility and performance impact

WP1, WP2, WP5, and WP6 change no code path. WP3 changes persisted bytes, needs the feature 24
decision, and ships in two releases. WP4 adds deletes that run outside commit transactions, bounded
per batch; acknowledgement semantics do not change.

## Risks and mitigations

- **A sweep removes a row a slow reader still needs.** Age and processed-state conditions together,
  tests under active leases, and the sweep is off by default.
- **WP3 breaks an unlisted reader.** The reader inventory is a precondition, and contract fixtures run
  in the `contracts` suite.

## Rollback

Revert per work package. WP4 can be disabled by configuration; deleted rows were already processed.
WP3 rollback follows its two-release rule: the write side can be reverted, the read side cannot once
rows without the fields exist.

## References

- [`hosting/src/storage_postgres_implementation/execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs)
- [`hosting/src/storage_postgres_implementation/visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs)
- [`hosting/src/storage_postgres_implementation/activation.rs`](../../hosting/src/storage_postgres_implementation/activation.rs)
- [`engine/host-api/src/domain/state/snapshot/durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs)
- [Telemetry and storage volume review](../analysis/telemetry-and-storage-volume.md)
