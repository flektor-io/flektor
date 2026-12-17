# RFC PERF-05: Streams, flow control, outbox leasing, Redis cleanup and in-memory entities

**Status:** Implemented 2026-11-16 in `054fc0adf7ca5b54da610ecba9913f9d422ca60f` (all six WPs;
signed); pending validation on Windows: `./scripts/check.sh` currently stops at `flektor-assemble`
with DEV-00's D17 failure, and `./scripts/check.sh api` requires `cargo-public-api 0.52.0`.
Focused tests for all six WPs pass, including Redis at 5,000 keys, the 4,096-member cache index,
and scheduler cancellation across 10,000 timers. B23 p50 improved 6.80x at 64 jobs and 4.42x at
1,000; size 1 was 15.5% slower. B20/B22 after timings and B21's 1 ms latency-injected p50 remain
pending on Windows because the installed `protoc.exe` fails to start with Windows error 623. The
existing B21 before lane also did not inject latency, so no 20x comparison is claimed. Exact
commands and results are in [the PERF-05 Windows measurement session](../analysis/measurements/2026-11-16-perf-05-windows.md).
A matched macOS before/after session on 2026-12-04 meets the B20 and B22 criteria: B20 allocation
blocks are 70.8% lower at 64 windows, and B22 moves from `k=1.14` to `k=0.12`. B21 remains pending.
See [the PERF-05/PERF-06 macOS measurement session](../analysis/measurements/2026-12-04-perf-05-06-macos.md).

**Owners:** `engine/runtime` (stream control, in-memory scheduler, in-memory entities),
`engine/adapters` (flow control), `infrastructure/control/redis`,
`infrastructure/storage/postgres` (job outbox).

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), section 5
("Workers, queues, scheduling, and streams": stream credit accounting, flow-control store,
Redis control plane, in-memory entity store, PostgreSQL outbox leasing) and section 8
(in-memory scheduler scans).

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B20-B23 need "before"
measurements first. Independent of PERF-01..04.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md) and, for the
Redis and PostgreSQL parts, the owning READMEs under `infrastructure/`. PostgreSQL and Redis tests
need Docker (`testcontainers_modules`); if Docker is unavailable, report that explicitly. Run
`git status --short` first. One commit per work package (WP).

## Summary

| WP | Change | Effect |
| --- | --- | --- |
| WP1 | Stream window inspection without `Value::clone` | removes a clone per pending window per scan |
| WP2 | Flow-control adapter scans use `get_many` | one state read per 128-key page instead of 128 |
| WP3 | Redis cleanup: pipelined release and chunked `DEL` | one round trip per batch instead of one per key |
| WP4 | PostgreSQL outbox: one set-based lease `UPDATE` | one statement instead of one per job |
| WP5 | In-memory entities: active-command index | claim/enqueue/stats independent of retained history |
| WP6 | In-memory scheduler: per-execution timer index | cancel/count independent of total timers |

## Evidence (verified in source)

### E1: stream credits clone and deserialize every pending window

[`engine/runtime/src/engine/control/stream.rs`](../../engine/runtime/src/engine/control/stream.rs):

```rust
fn stream_credits(run: &StreamRunState) -> Result<(u32, u64), CoreError> {
    for state in run.pending_windows.values().filter(|w| w.status != StreamWindowStatus::Failed) {
        let window: StreamWindow = serde_json::from_value(state.window.clone())...;
```

and `validate_window_sequence` does the same for every pending window
(`serde_json::from_value::<StreamWindow>(state.window.clone()).ok()`) before taking the maximum
sequence for the partition. `pending_windows` is a `BTreeMap<String, StreamWindowState>` whose
`window` field is a `serde_json::Value`
([`engine/domain/src/state/snapshot/stream.rs`](../../engine/host-api/src/domain/state/snapshot/stream.rs)).
`StreamWindow` carries only bounded metadata
([`engine/ports/src/ports/stream.rs`](../../engine/host-api/src/ports/stream.rs), `payload_reference`
is "an opaque provider-owned handle; it must not contain payload bytes"). The set size is bounded:
`STREAM_MAX_IN_FLIGHT_WINDOWS = 64`, and effective limits are validated against it
(`max_in_flight_windows > STREAM_MAX_IN_FLIGHT_WINDOWS` is rejected); new reads stop when credits
are exhausted, and a failed window ends the run (`STREAM_PARTITION_FAILED`). **Consequence:**
the per-step work is `O(64)` small deserializations, a bounded constant, not the unbounded
quadratic the analysis describes for an arbitrary `Wp`. The clone is still pure waste.

### E2: the flow-control adapter scans keys one read at a time

[`engine/adapters/src/flow_control.rs`](../../engine/runtime/src/adapters/flow_control.rs),
`release_execution` and `flush_debounce`: `list_keys(.., 128)` pages the namespace, then
`for key in &page.keys { self.state.get(context, &scope, key).await? ... }`.
`StateStorePort::get_many(&self, ctx, scope, keys: &[StateKey]) -> Result<BTreeMap<StateKey,
StateEntry>, CoreError>` already exists
([`engine/ports/src/ports/state.rs`](../../engine/host-api/src/ports/state.rs)). Work is `O(K)`
reads per call (`K` = flow-control keys in the namespace); each of the `K` reads is a separate store
round trip. `admit`/`update` rewrites the whole `FlowControlRecord` (leases, window grants) per
admission with up to `MAX_CAS_ATTEMPTS = 16` retries.

### E3: Redis cleanup issues one command per key

[`infrastructure/control/redis/src/flow_control.rs`](../../infrastructure/control/redis/src/flow_control.rs),
`release_execution_inner`: `SCAN cursor MATCH <family>:* COUNT 128`, then for every returned key
`serde_json::to_string(&canonical)` (loop invariant, recomputed per key) and one
`plane.invoke(&RELEASE_SCRIPT, &[key], &args)` round trip. [`cache_store.rs`](../../infrastructure/control/redis/src/cache_store.rs),
`invalidate_index`: `SMEMBERS`, then one `DEL` per member (bounded by `MAX_INDEX_MEMBERS = 4_096`),
then `DEL` of the index key. Keys are built as
`"{prefix}{family}:{{{scope_digest}}}:{key_digest}"` (`plane.rs::key_with_scope_digest`), so all keys
of one scope share a hash tag and map to one cluster slot. Every `plane.command`/`invoke` acquires an
`in_flight` semaphore permit, applies `command_timeout`, and clones the `ConnectionManager`.

### E4: outbox leasing updates one row at a time inside one transaction

[`infrastructure/storage/postgres/src/job_outbox.rs`](../../hosting/src/storage_postgres_implementation/job_outbox.rs),
`lease_pending`: one `SELECT ... FOR UPDATE SKIP LOCKED` (up to
`limit + 64` capped by `MAX_JOB_DELIVERY_BATCH`), then for each accepted job a separate
`UPDATE ... SET attempts = attempts + 1, lease_owner = $2, lease_token = $3, lease_expires_at =
clock_timestamp() + make_interval(secs => $4) WHERE job_id = $1 AND quarantined_at IS NULL AND
attempts < $5` with a fresh `Uuid::new_v4()` token per job. `limit <= MAX_POSTGRES_JOB_OUTBOX_BATCH`
(1,000 per the analysis). The transaction therefore holds locks across up to `limit` sequential
round trips. The result of each `UPDATE` (`rows_affected`) is ignored.

### E5: in-memory entity operations scan retained history

[`engine/runtime/src/entity/in_memory.rs`](../../engine/runtime/src/entity/in_memory.rs):
`claim_inner` iterates `state.inbox.values_mut()` (all commands including terminal ones) to expire
or renew leases, then `inbox.values().filter(Pending).min_by_key(seq)`; `enqueue` counts
non-terminal commands with a full scan; `stats` scans twice. `complete`, `fail`, `cancel` mark
commands terminal but nothing removes them or `command_attempts`; the cap
`DEFAULT_MAX_INBOX_ENTRIES = 1_024`
([`engine/ports/src/entity/command.rs`](../../engine/host-api/src/entity/command.rs)) applies only to
non-terminal commands. One `Mutex<BTreeMap<EntityRef, EntityState>>` guards all entities;
`lease_outbox` walks every entity's outbox and `ack_outbox` searches entity by entity. The store is
used by the default in-memory Host
(`hosting/src/host/builder.rs`: `InMemoryEntityStore::new()`, `InMemoryEntityInbox::new(..)`). The
PostgreSQL entity store has the same retention behavior (`infrastructure/storage/postgres/src/entities.rs`
counts non-terminal commands by scanning `state.inbox`), so retention itself is a shared, existing
semantic that this RFC does not change.

### E6: the in-memory scheduler scans all timers per cleanup

[`engine/runtime/src/in_memory_scheduler.rs`](../../engine/runtime/src/in_memory_scheduler.rs):
`cancel_execution` runs `pending.extract_if(|_, timer| &timer.execution == execution)` and
`pending_for` runs `values().filter(..).count()` over `Arc<Mutex<HashMap<String, PendingTimer>>>`,
`O(P)` in all pending timers of the process. Callers:
`engine/runtime/src/local/volatile_cleanup.rs` (per cleaned execution).

## Decided exclusions

1. **Stream incremental credit counters** (analysis: "Track pending stream credit totals
   incrementally"). E1 shows `Wp <= 64`, so per-step work is bounded and small. Adding persisted
   counters to `StreamRunState` would add a persisted-state invariant to maintain at 32+ mutation
   sites for no asymptotic gain. Rejected. WP1 removes the clone only.
2. **Removing the second range read in `commit_window`.** It is an integrity check
   (`ARTIFACT_WINDOW_DIGEST_MISMATCH`); removing it weakens a guarantee. Not changed.
3. **Flow-control secondary indexes** (execution to keys, token to key), for both the adapter and
   Redis. They change persisted adapter state or require atomic Lua index maintenance and TTL
   consistency across `ADMIT_SOURCE` and the release script. `O(K)` scans remain; WP2/WP3 cut their
   round trips. Revisit only with B21 data showing `K` large in practice.
4. **Splitting flow-control grants into separate keys / replacing exact grant history.** Changes
   idempotency semantics (`window.grants.contains_key(&lease_id)`). Not changed.
5. **`FairScheduler` partial selection** (analysis: "sort before truncation"). `FairScheduler`
   (`engine/runtime/src/queue/scheduler.rs`) has no production caller (the only reference outside
   its file is a name string in `contract_engine/artifact.rs`), and `max_queues_per_round` defaults to
   64. Not changed.
6. **Terminal-command pruning in entity stores.** It would change command-id deduplication and
   receipt lookup semantics shared with the durable store. Not changed (WP5 removes the history
   dependence without pruning).

## Decided design

### WP1. Stream windows without cloning

In `stream.rs` replace `serde_json::from_value::<StreamWindow>(state.window.clone())` with
`StreamWindow::deserialize(&state.window)` (serde_json implements `Deserializer` for `&Value`; add
`use serde::Deserialize;` at the module top). For `validate_window_sequence` define a private
borrowed view

```rust
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingWindowView<'a> {
    #[serde(borrow)] partition_id: &'a str,
    sequence: u64,
    #[serde(borrow)] cursor_after: &'a str,
}
```

and select the maximum-`sequence` entry for the partition without allocating; clone the single
winning `cursor_after` only if needed for the comparison (compare as `&str`). Unknown fields are
ignored (the view omits `deny_unknown_fields`; `StreamWindow` itself keeps it). Failure behavior
must stay: windows that do not deserialize are skipped in `validate_window_sequence` (`.ok()`),
and make `stream_credits` return the same `InvalidCommand("invalid persisted stream window")` error
(keep full `StreamWindow` deserialization there so `deny_unknown_fields` still applies; only the
clone is removed). Tests: credits and sequence validation unchanged for valid, malformed, and
extra-field windows (differential against the old code in the test module).

### WP2. Flow-control scans with `get_many`

In `release_execution` and `flush_debounce`, after `list_keys`, fetch the page with one
`self.state.get_many(context, &scope, &page.keys).await?` and iterate `page.keys` in order using the
returned map (`BTreeMap<StateKey, StateEntry>`); a key absent from the map is skipped exactly like
`get` returning `None`. The CAS write per modified key (`apply` with `expected_revision`) is
unchanged. Behavior and ordering are identical. If a `StateStorePort` implementation limits
`get_many` batch sizes, keep the page at 128 (already the case). Tests: existing
`flow_control.rs` tests pass; add a counting `StateStorePort` wrapper test asserting one
`get_many` per page and zero `get` calls in the scan.

### WP3. Redis cleanup batching

3a. `release_execution_inner`: serialize `canonical` once before the `SCAN` loop. For each `SCAN`
batch, execute the release script for all returned keys in one pipeline. Add to `plane.rs`:

```rust
pub(crate) async fn invoke_many<T>(&self, script: &Script, calls: &[(String, Vec<String>)])
    -> Result<Vec<T>, RedisControlError> where T: redis::FromRedisValue
```

implemented with `redis::pipe()` (one `in_flight` permit, one `command_timeout` for the batch) and
`Script::prepare_invoke()` per call, using the pipeline API of the pinned `redis` crate
(`Cargo.toml` workspace version; confirm `Pipeline::invoke_script` or send `EVALSHA` through
`redis::cmd`). Each script execution stays atomic and independent; do not wrap the pipeline in
`MULTI`. Keep the final `SET` of the release marker after the loop and the early `GET` marker check.
Standalone-only behavior (the adapter restricts this scan to standalone Redis) is unchanged.

3b. `invalidate_index`: replace the per-member `DEL` loop with chunks of at most 256 members per
`DEL k1 k2 ...` command (up to 16 commands for the 4,096 bound), all in the scope's hash slot
(members are cache keys created by the same scope, so they share the `{scope_digest}` tag; assert
this with a unit test over `plane.key`). Keep `invalidate_generation` first, the
`MAX_INDEX_MEMBERS` check, and the final `DEL` of the index key.

Tests (Docker, real Redis via the existing integration setup in
`infrastructure/control/redis/tests`; check the directory for the harness): release over 2,000 keys
releases exactly the same leases as the sequential implementation; invalidation of a 4,096-member
index deletes all members and the index key; command counting (`MONITOR` or a counting connection
wrapper) shows `ceil(K/128)` pipelines and `ceil(N/256)` `DEL`s.

### WP4. Set-based outbox lease

Collect accepted jobs during the loop (`Vec<(job_id, lease_token)>` alongside `jobs`), keep the
per-row quarantine `UPDATE`s as they are (rare), and after the loop run one statement:

```sql
UPDATE flektor_internal_job_outbox AS outbox
SET attempts = outbox.attempts + 1, lease_owner = $2, lease_token = leased.token,
    lease_expires_at = clock_timestamp() + make_interval(secs => $3)
FROM UNNEST($1::text[], $4::text[]) AS leased(job_id, token)
WHERE outbox.job_id = leased.job_id AND outbox.quarantined_at IS NULL AND outbox.attempts < $5
```

binding `job_ids`, `owner`, `lease_seconds`, `tokens`, `MAX_JOB_DELIVERY_ATTEMPTS`. Each job keeps its
own `Uuid::new_v4()` token. Preserve exact semantics: rows are locked by the preceding
`FOR UPDATE SKIP LOCKED` in the same transaction, so the `WHERE` always matches; the previous code
ignored `rows_affected`, keep ignoring it (do not add a new failure mode). Check that the column
types are `text` (read the migration that creates `flektor_internal_job_outbox`, `0020_internal_job_outbox.sql`)
and adjust the array casts. Quarantine-before-lease ordering inside the transaction is irrelevant
because they touch different rows.

Tests in `postgres_job_outbox.rs`: a batch of 256 leases yields distinct tokens, attempts
incremented by exactly 1, `lease_expires_at` in the future, owner set; a mixed batch with invalid
payloads and rows at the attempt limit quarantines them (metrics count unchanged) and leases the rest;
concurrent callers never lease the same job (existing test).

### WP5. In-memory entity active-command index

Introduce a private wrapper in `in_memory.rs`:

```rust
struct Slot { state: EntityState, active: BTreeSet<String> /* non-terminal command ids */ }
```

and change `EntityStateMap.states` to `Arc<Mutex<BTreeMap<EntityRef, Slot>>>`. Maintain `active` at
every status transition: insert in `enqueue`; remove in `complete`, `fail` (when it reaches a
terminal status), `cancel`, and `expire_command`; leave unchanged for Pending to Running and back.
Route all status mutations through one helper `fn set_status(slot: &mut Slot, id, status)` that
updates `active` from `status.is_terminal()`, so a missed call site is impossible. Then:

- `claim_inner`: iterate `slot.active` (at most `DEFAULT_MAX_INBOX_ENTRIES`) instead of
  `inbox.values_mut()`; choose the pending command with the minimum `seq` among them;
- `enqueue`: `active.len()` replaces the full count;
- `stats`: `pending`/`running` from iterating `active`, `terminal = inbox.len() - active.len()`,
  `total = inbox.len()`;
- `lease_outbox`/`ack_outbox`: add `outbox_index: BTreeMap<String, EntityRef>` (event id to owner)
  maintained where `command_outbox` entries are inserted and removed, so `ack_outbox` is
  `O(log En)`; `lease_outbox` iterates only entities with non-empty outboxes (maintain a
  `BTreeSet<EntityRef>` of such entities).

`InMemoryEntityStore` methods (`load`, `acquire`, `renew`, `release`, `commit`, `read`) operate on
`slot.state`; keep their behavior. Do not prune terminal commands. Observable results (receipts,
statuses, ordering, errors) must be identical: add a differential test that runs a random
sequence of operations (enqueue, claim, complete, fail, cancel, expire via clock advance,
stats) against the old and new implementation (keep the old module as `#[cfg(test)]
mod reference` copied from the baseline commit) and compares every returned value.

### WP6. In-memory scheduler per-execution index

Replace `pending: Arc<Mutex<HashMap<String, PendingTimer>>>` by a struct guarded by the same mutex:

```rust
struct Timers { by_id: HashMap<String, PendingTimer>, by_execution: HashMap<ExecutionRef, HashSet<String>> }
```

Update `schedule` (insert into both), the timer task (remove from both when fired or cancelled),
`cancel` (remove from both), `cancel_execution` (take the id set for the execution, remove those
ids from `by_id`, cancel each timer), `pending_for` (`by_execution.get(..).map_or(0, HashSet::len)`),
and `Drop`. Keep error messages. Tests: the existing scheduler tests at the bottom of the file
(`cancel_execution`, `pending_for`) pass; add tests for fired timers leaving no index entry and for
cancelling one id.

## Implementation plan (ordered)

1. Confirm PERF-00 "before" files for B20-B23.
2. WP4 (self-contained; Docker). Commit.
3. WP2, then WP3 (Docker for Redis). Commits.
4. WP1.
5. WP5 and WP6 with their differential and unit tests.
6. Record "after" sessions.

## Test plan and commands

- Iteration: `./scripts/check.sh fast flektor-runtime`, `fast flektor-adapters`,
  `fast flektor-infrastructure-control-redis`, `fast flektor-infrastructure-storage-postgres`.
- Focused: `cargo test -p flektor-runtime entity`, `cargo test -p flektor-runtime scheduler`,
  `cargo test -p flektor-adapters flow_control`,
  `cargo test -p flektor-infrastructure-storage-postgres --test postgres_job_outbox` (Docker),
  `cargo test -p flektor-infrastructure-control-redis` (Docker).
- Before finishing: `./scripts/check.sh affected flektor-runtime flektor-adapters
  flektor-infrastructure-control-redis flektor-infrastructure-storage-postgres`,
  `./scripts/check.sh api`, then `./scripts/check.sh`.

## Validation notes (DEV series)

The state types read by WP1 live in `engine/domain/src` and the stream ports in `engine/ports/src` (compiled by `flektor-host-api`); the edited code is in `flektor-runtime`, `flektor-adapters` and the infrastructure crates, whose tests run under their own packages. PostgreSQL and Redis tests need Docker: report them as not run when it is unavailable. Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before | After |
| --- | --- | --- |
| B20 `stream_credit` (64 windows) | clone + deserialize per window | allocation blocks at least 60% lower; same results |
| B21 `flow_control_release` (K = 10,000, latency-injected store) | `K` single reads | `ceil(K/128)` batch reads; `p50` at least 20x lower with 1 ms injected latency |
| B22 `entity_inbox` (10,000 retained commands) | `k >= 0.9` in retained commands | claim/enqueue/stats `k < 0.2` in retained commands |
| B23 `outbox_lease` (batch 1,000) | 1,000 sequential `UPDATE`s | 1 `UPDATE` (+ rare quarantines); statement count asserted by test |
| Redis cleanup (K = 5,000; 4,096-member index) | one command per key/member | `ceil(K/128)` pipelines, `ceil(N/256)` `DEL`s; same final Redis state |
| `InMemoryScheduler` cleanup (10,000 timers) | `O(P)` per cleanup | `O(timers of that execution)` |

A finding whose "before" does not show the claimed behavior is rejected and noted here.

## Implementation results

- WP1 preserves full `StreamWindow` validation for credits and uses a borrowed view for sequence
  validation. Its differential test covers valid, malformed, and extra-field windows.
- WP2 reads each ordered key page with one `get_many`; the focused test confirms one batch fetch
  and zero individual `get` calls for both release and debounce scans.
- WP3 pipelines 5,000 Redis releases in 39 scan-page pipelines (the Redis `COUNT 128` value is a
  hint, so a page may contain slightly more than 128 keys) and deletes the 4,096-member index in
  16 member commands plus the final index delete. All leases can be reacquired afterward.
- WP4 leases accepted jobs with one set-based `UPDATE`, retaining per-row quarantine updates and
  concurrent `SKIP LOCKED` behavior. The Docker integration test counts statements and checks
  attempt-limit and invalid-payload quarantine.
- WP5 keeps active command IDs and pending outbox entities in memory while retaining terminal
  history. A deterministic randomized differential test compares operations and results with the
  baseline implementation.
- WP6 keeps both timer indexes consistent on fire, single cancel, execution cancel, and drop. The
  scale test cancels one execution's 5,000 timers among 10,000 without removing the other bucket.

Windows B23 p50/p95 rows and the remaining measurement limitations and validation status are in
the linked session and closure report.

## Compatibility and contract impact

- No persisted-state, protobuf or contract changes. Flow-control and entity records are unchanged;
  WP5 indexes are in-memory only.
- Public API: none expected (all changes are private). `plane.rs::invoke_many` is `pub(crate)`.
  Run `./scripts/check.sh api`.
- PostgreSQL: no migration (WP4 changes the statement only; verify the array element type).
- Redis: script bodies are unchanged; only invocation batching changes. Scripts remain loaded via
  `control_scripts()`.

## Risks and mitigations

- WP3 pipeline partial failure: a pipeline error mid-batch leaves some scripts applied; this is
  safe because each release is idempotent and the final marker is written only after the full scan
  succeeds (same as before). Surface the first error.
- WP4: a lock-skipped row is never in the batch; the `WHERE` guards keep the old conditions.
- WP5: index drift. The single `set_status` helper and the differential test over random
  sequences guard it.
- WP6: lost index entries on timer fire; covered by tests.

## Rollback

Independent commits; revert any. No migrations to undo.

## References

- [`engine/runtime/src/engine/control/stream.rs`](../../engine/runtime/src/engine/control/stream.rs)
- [`engine/adapters/src/flow_control.rs`](../../engine/runtime/src/adapters/flow_control.rs)
- [`infrastructure/control/redis/src/flow_control.rs`](../../infrastructure/control/redis/src/flow_control.rs),
  [`cache_store.rs`](../../infrastructure/control/redis/src/cache_store.rs),
  [`plane.rs`](../../infrastructure/control/redis/src/plane.rs)
- [`infrastructure/storage/postgres/src/job_outbox.rs`](../../hosting/src/storage_postgres_implementation/job_outbox.rs)
- [`engine/runtime/src/entity/in_memory.rs`](../../engine/runtime/src/entity/in_memory.rs)
- [`engine/runtime/src/in_memory_scheduler.rs`](../../engine/runtime/src/in_memory_scheduler.rs)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
