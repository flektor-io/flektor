# RFC PERF-18: Statements and bytes per durable PostgreSQL transition

**Status:** Proposed 2026-12-05. WP1's commit measurement was recorded on 2026-12-06
([record](../analysis/measurements/2026-12-06-perf-18-wp1-commit-shape.md)): 10 statements per plain
durable transition, 11 with fencing, 16 with one visibility attribute, and 17 with both. The durable
Host run was recorded the same day ([record](../analysis/measurements/2026-12-06-perf-18-wp1-claim-renewals.md)):
one claim renewal per activation, 2 of about 10 non-transaction statements, for a 40-node chain of
12 ms nodes; runs with two or more concurrent executions stalled until the 60 s job lease expired because the worker's `select!` dropped an in-flight receive after it had leased jobs. The worker loop was fixed on 2026-12-13 (the record's follow-up section): the same harness with five executions now completes in 5.41 s against a 90 s timeout before. The owner decided
WP2 (record only) and WP4 (keep the immediate renewal) on 2026-12-06. WP3 was implemented on
2026-12-13 after its measurement ([record](../analysis/measurements/2026-12-13-perf-18-wp3-definition-parse.md))
showed the definition parse at 5% to 16% of a plain commit for 40 to 160 nodes. WP5's gate was checked on
2026-12-15 ([record](../analysis/measurements/2026-12-15-perf-18-wp5-gate-history-length.md)):
between 32 and 2,048 commits event bytes grow 5.9 times, but the event insert costs under 6% of a
commit, so event bytes do not dominate and WP5 is rejected for now; it also still needs an owner
decision under feature 24.

**Priority:** **P2** for the credit decision adoption series. The release workload is stateless, so
this RFC is off its critical path; it applies to durable Hosts.

**Owners:** `infrastructure/storage/postgres` (execution commit, load, events, claims),
`engine/runtime/src/engine/claims.rs` (heartbeat), `engine/ports` (event schema, only for WP5). The
storage owner reviews it; the runtime owner reviews WP4.

**Source analysis:** [Performance limits on the path to release](../analysis/release-performance-bottlenecks.md)
("Costs outside the single-origin Rust test", durable execution row).

**Code baseline:** `60e4a581` (2026-12-05). Recheck symbols before implementation.

**Dependencies:** [PERF-02](RFC-PERF-02-durable-history-and-commit.md), whose WP3 and WP4 already
write `definition_json` only when it changes and stop persisting the event's before-view, and whose
decided exclusions 1, 3, and 4 this RFC respects or reopens explicitly; [PERF-00](RFC-PERF-00-measurement-baseline.md)
lanes B15 and B16 in `infrastructure/storage/postgres/tests/postgres_measurements.rs`;
[DUR-00](RFC-DUR-00-durable-failure-boundaries.md) failure-boundary tests;
[feature 24](../features/24-versioning-compatibility-and-contracts.md) for WP5.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), PERF-02, and DUR-00.
Fencing, revision conflicts, duplicate-transition receipts, outbox atomicity, visibility ordering,
and crash replay must not change. Each WP is measured alone against the WP1 baseline.

## Summary

`PostgresExecutionStore::commit_delta` commits one transition in one transaction. In the common
path it issues a duplicate check, a locked load of the execution row, a second duplicate check,
fence checks, the row update, a sequence query, the event insert, one insert per emitted job, outbox
message, and event, and visibility updates. Each node activation in a durable Host also renews its
claim once as soon as the heartbeat task starts. Some of these statements protect semantics; others
repeat work. This RFC measures the shape, then removes repeated work that does not protect a
guarantee.

## Evidence (verified in source, 2026-12-05)

In `commit_delta` ([`infrastructure/storage/postgres/src/execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs)):

1. `BEGIN`.
2. `duplicate_commit_on`: `SELECT event_json FROM flektor_execution_events WHERE execution_id, run_id,
   transition_id`. On a hit it decodes the stored event, including its full after-view.
3. `load_view_on(..., for_update = true)` ([`storage.rs`](../../hosting/src/storage_postgres_implementation/storage.rs)):
   `SELECT view_json, definition_json ... FOR UPDATE`, decoded as `Json<Value>` and then through
   `restore_view` into `ExecutionView` and `WorkflowDocument`.
4. `duplicate_commit_on` again, now under the row lock.
5. When the delta carries engine fencing, `SELECT epoch FROM flektor_engine_membership ... FOR SHARE`.
6. One `SELECT fencing_token FROM flektor_resource_locks ... FOR SHARE` per lock fence.
7. When the delta carries a claim fence, `SELECT ... FROM flektor_node_claims ... FOR SHARE`.
8. `UPDATE flektor_executions` with the encoded view, and `definition_json` only when the definition
   changed (PERF-02 WP3).
9. Control or migration receipt writes, when present.
10. `SELECT COALESCE(MAX(sequence) + 1, 0) FROM flektor_execution_events` for the execution. The
    primary key `(execution_id, run_id, sequence)` serves this lookup, so it costs a round trip, not a
    scan.
11. `append_event`: one insert whose `event_json` encodes the full after-view (the definition is
    `serde(skip)`; the before-view is absent since PERF-02 WP4).
12. `append_outbox`: one insert per job, outbox message, and event in the effects.
13. `PostgresVisibilityIndexer::append_update_on` ([`visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs)):
    an update of `flektor_visibility_scopes` plus attribute-schema and attribute queries when
    attributes are declared.
14. `COMMIT`.

`flektor_execution_events` references `flektor_executions` with `ON DELETE CASCADE`
([migration 0001](../../hosting/src/migrations/0001_execution_authority.sql)),
so a stored event cannot outlive its execution row.

`Engine::start_heartbeat` ([`engine/runtime/src/engine/claims.rs`](../../engine/runtime/src/engine/claims.rs))
spawns a task with `renew_immediately = true`: it calls `renew_claim` (an `UPDATE flektor_node_claims`
in PostgreSQL) as soon as it starts, then every `max(claim_lease / 3, 10 ms)`. The task runs
concurrently with the operator. If renewal fails or no fencing token is found, it sets
`ownership_lost` and cancels the activation.

## Goals and non-goals

Goals:

- Record statements, bytes written, and time inside the transaction per transition.
- Remove statements and decodes that repeat work without protecting a guarantee.

Non-goals:

- Changing the at-least-once contract, fencing rules, or visibility ordering
  (PERF-02 exclusion 3 stands).
- Changing the event schema outside WP5.

## Decided design

### WP1. Statement and byte baseline

Extend `postgres_measurements.rs` with a lane that commits 32 and 128 transitions with fixed-size
deltas to one execution, with and without engine fencing, claims, and one declared visibility
attribute. Record per transition: statements from `pg_stat_statements` (calls and total time per
query text), `pg_column_size(view_json)`, event bytes, WAL bytes (`pg_current_wal_lsn` difference),
and wall time inside the transaction. Add one durable Host run of a 40-node workflow and record
claim renewals per activation. Measurement only.

### WP2. One duplicate check, after the row lock

Decision, 2026-12-06 (owner): record the measurement and do not implement. WP1 shows one duplicate
check of 10 statements (1 of 17 with fencing and visibility) and about 14% of commit wall time in the
database, so the saving is one round trip, roughly 0.1 to 0.2 ms of 2.5 ms on the loopback path. WP2
stays a candidate: it becomes material only if a real network path makes that round trip dominant.

Remove the pre-lock `duplicate_commit_on`. The post-lock check already decides duplicate
transitions with the row held, and the cascade guarantees that a stored event implies an existing
row. Behavior change: a duplicate retry now takes the row lock briefly before returning its stored
commit. Test: duplicate commit under concurrent commits to the same execution returns the same
`TransitionCommit`, a duplicate after a successful commit returns the stored commit, and a duplicate
for a missing execution returns `ExecutionNotFound` as before.

### WP3. Parsed definitions shared by hash

PERF-02 exclusion 4 kept the `definition_json` parse because every caller needs the definition. This
WP keeps the definition and avoids re-parsing it: decode `view_json` first, then look up an
`Arc<WorkflowDocument>` in a bounded store-level cache keyed by the view's `definition_hash`, and
decode `definition_json` only on a miss. Views whose `definition_hash` is the legacy empty value
bypass the cache. To avoid transferring `definition_json` on a hit, select it in a second query only
on a miss; measure whether the saved bytes outweigh the extra round trip on a miss before choosing.
The cached document must be byte-identical to a fresh decode; a test compares them for every
fixture workflow. Cache bound and eviction follow [CAP-01](RFC-CAP-01-bounded-definition-registry.md).

Implemented, 2026-12-13. `ParsedDefinitionCache` in
`hosting/src/storage_postgres_implementation/definition_cache.rs` holds up to 32 parsed definitions
per PostgreSQL store in least-recently-used order, and every view restore goes through it. The
definition hash leaves out trigger ids, so it does not identify the stored bytes alone: a hit also
requires the stored `definition_json` bytes to equal the bytes the cached document was parsed from,
and a mismatch parses again and replaces the entry. Equal bytes always decode to the same document.
Because the comparison needs the bytes, loads keep the single query and select `definition_json` on
every load; the second query on a miss was not adopted. The measurement record gives the parse cost
it removes: 0.14 ms at 40 nodes and 0.41 ms at 160 nodes per load, against about 1 µs for the
comparison. Unit tests compare cached and fresh decodes for the contract fixture workflows, and a
PostgreSQL test asserts that two executions of one definition share one parsed document and that
legacy views do not.

### WP4. Heartbeat without an immediate renewal (decision required)

Starting the heartbeat with a sleep removes one `UPDATE flektor_node_claims` for every activation
shorter than the renewal interval. It also delays detection of a lost claim, and the resulting
cancellation, by up to one interval; durable commits stay fenced either way. The runtime owner
decides with these tests: claim stolen during a short activation (the commit must fail fencing as
today), claim stolen during a long activation (cancellation within one interval), missing fencing
token at start (today cancels at once; the decision must state the new behavior). If the owner keeps
the immediate check, keep it and record why.

Decision, 2026-12-06 (owner): keep the immediate renewal. The durable run removes 2 of about 10
non-transaction statements per short activation, no time saving was measured, and the immediate
check detects a lost claim at once. WP4 is closed without a code change.

### WP5. Delta events with checkpoints (gated)

The event after-view makes stored event bytes grow as Θ(H × T) over a history of H transitions.
PERF-02 exclusion 1 requires, before changing it, a versioned event schema (`EVENT_SCHEMA_VERSION`
2 with a versioned reader) and migration of the four readers that need a full after-view. Start this
WP only if WP1 shows event bytes or WAL dominating commit time at the history lengths of a supported
workload, and only with an owner decision under feature 24. Design it in its own architecture note:
delta events, a full checkpoint every K transitions, bounded restore, atomic outbox, fences, old-reader
compatibility, and crash replay.

**Gate not met 2026-12-15; not started.** The event `INSERT` is 5.8% of a 14.4 ms commit at 2,048
transitions, so delta events could save under 6%. Reopen only if a workload shows event bytes or WAL
dominating commit time and the owner decides under feature 24.

## Validation

- WP1 numbers before and after each WP on the same database version and configuration.
- `cargo test -p flektor-infrastructure-storage-postgres` integration suites, including conformance, failures, and
  DUR-00 recovery tests.
- `./scripts/check.sh affected` for the storage and runtime packages, and the full check before
  closing. WP5 adds the `contracts` and `api` suites.

## Compatibility and performance impact

WP1–WP3 change no persisted format and no public API. WP4 changes when ownership loss is detected,
not commit fencing. WP5 changes the persisted event format and is a compatibility decision.

## Risks and mitigations

- **Duplicate retries contend on the row lock (WP2).** Measure duplicate-heavy retries in WP1; keep
  the pre-lock check only if contention is material.
- **Stale cached definitions (WP3).** The key is the definition hash, and a hit also requires equal
  stored bytes, so a cached document is always the decode of the bytes being loaded; tests assert
  this, and legacy views bypass the cache.

## Rollback

Revert per WP. WP5 needs its own rollback plan for written delta events.

## References

- [`infrastructure/storage/postgres/src/execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs)
- [`infrastructure/storage/postgres/src/storage.rs`](../../hosting/src/storage_postgres_implementation/storage.rs)
- [`engine/runtime/src/engine/claims.rs`](../../engine/runtime/src/engine/claims.rs)
- [Release performance analysis](../analysis/release-performance-bottlenecks.md)
