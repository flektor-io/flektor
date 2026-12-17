# RFC PERF-02: Durable history growth and the commit path

**Status:** implemented 2026-11-16 (code commit 604e82a); pending validation on Linux. Exact
commands and Windows outcomes are recorded below.

Implementation summary: WPs 1–5 are in 604e82a. B14, B15 event-byte reduction, and B16 meet
their measured targets. B12 misses its latency and allocation criteria; its segmented working set
is unchanged within run-to-run spread. B13 remains linear, but the isolated WP4b probe misses the
40% allocation target at 10,000 entries. See the [PERF-02 Windows measurement](../analysis/measurements/2026-11-16-perf-02-windows.md).

**Owners:** `engine/runtime` (commit, wiring), `engine/domain` (`Timeline`), `engine/ports`
(`TransitionDelta`), `infrastructure/storage/postgres` (execution commit, visibility).

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), sections 3
("Planner, transitions, and runtime state": timeline copy-on-write, incident derivation,
redaction and artifact scans) and 4 ("Durable commits, replay, and visibility").

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree. Verify symbols
before editing.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B12-B16 need "before"
measurements first. [PERF-03](RFC-PERF-03-replay-model.md) is independent.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [feature 24](../features/24-versioning-compatibility-and-contracts.md)
(persisted execution state and journal records are compatibility-sensitive) and
[`ARCHITECTURE.md`](../../ARCHITECTURE.md) (Core crates must not depend on SQLx; PostgreSQL
migrations are forward-only and checksummed). Run `git status --short` and preserve existing
changes. Implement the work packages (WP) in order, one commit each. PostgreSQL tests need Docker
(`testcontainers_modules`); if Docker is unavailable, say so in the report instead of skipping
silently.

## Summary

Every committed transition currently pays costs proportional to the whole history of the
execution, although only the new transition changed. This RFC removes the costs that can be
removed without changing persisted semantics and records, with reasons, the larger costs that this
RFC deliberately leaves in place.

Implemented here:

- WP1: skip the whole-timeline incident derivation when it provably yields nothing.
- WP2: remove per-node and per-level `clone()` calls from artifact reference scanning.
- WP3: stop rewriting `definition_json` on every PostgreSQL commit.
- WP4: stop persisting the never-read `before` view in every event, and avoid the second timeline
  copy in `materialize`.
- WP5: skip the visibility cardinality query when the attribute value did not change.

Not implemented, with decisions: see "Decided exclusions".

## Evidence (verified in source)

### E1: incident derivation scans the whole base timeline on every incident-free commit

[`engine/runtime/src/engine/commit.rs`](../../engine/runtime/src/engine/commit.rs),
`commit_mutation`:

```rust
let existing_incidents = if snapshot.incidents.is_empty()
    && transition_base.incidents.is_empty()
    && !transition_base.timeline.is_empty()
{
    state::derive_from_timeline(&execution_id, invocation_id, &transition_base.timeline,
                                &transition_base.nodes)?
} else { snapshot.incidents.clone() };
```

`derive_from_timeline`
([`engine/domain/src/state/incident.rs`](../../engine/host-api/src/domain/state/incident.rs)) calls
`reconcile` once per timeline entry; each call does `existing.to_vec()`, validates every existing
incident, calls `Component::validate`, and finally sorts with `sort_by_key` cloning `node_id`.
For an execution without incidents (the normal case) the condition is true on every commit, so each
commit costs `O(T)` (timeline entries) with `T` growing by the number of events: `O(H * T)` over a
run. `incident_type` (same file) returns `None` unless the entry has a failure/error `behavior`
or is an `ExecutionSuspended` entry with a `cause`; therefore a timeline with no such entry
derives an empty list.

### E2: artifact reference scanning clones every JSON subtree at every level

[`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs):

```rust
pub(crate) fn collect_artifact_refs(value: &Value, references: &mut Vec<ArtifactRef>) {
    if let Ok(reference) = serde_json::from_value::<ArtifactRef>(value.clone())
        && reference.validate().is_ok() { references.push(reference); return; }
    match value { Value::Array(..) => recurse, Value::Object(..) => recurse, _ => {} }
}
```

`value.clone()` runs for **every node of the JSON tree**, so a subtree at depth `d` is cloned `d`
times: `O(s * depth)` copies for an output of size `s`. Callers pass
`&Value::Object(node.output.clone())`, adding one more full copy per node. The scan runs from
`artifact_refs_in_snapshot` (called by `commit_mutation` before every commit that has an
artifact store path, and again by `promote_artifact_refs` after the commit), from
`attach_artifact_provenance`, and from `offload_snapshot` / `view_has_blob_refs`
(`BlobRef::from_value(&Value::Object(node.output.clone()))`). `ArtifactRef`
([`engine/ports/src/ports/artifact.rs`](../../engine/host-api/src/ports/artifact.rs)) is
`#[serde(rename_all = "camelCase", deny_unknown_fields)]` with required `artifactId`.

### E3: PostgreSQL rewrites `definition_json` on every commit

[`infrastructure/storage/postgres/src/execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs),
`commit_delta`: the `UPDATE flektor_executions SET revision, view_json, definition_json, ...`
always binds `Json(Self::encode(&*view.definition)?)`, serializing and writing the whole workflow
definition. `definition_json` is read by `load_view_on` (`storage.rs`), ingress
(`ingress.rs`: `definition_json->'event_catalog'`), and the visibility rebuild
(`visibility.rs`). The only commit that changes the definition is a state migration
(`delta.state_migration`, where `view.definition = target_definition`).

### E4: every event persists a full `before` view that no production code reads

`commit_delta` builds `ExecutionEvent { before: Some(Arc::new(before)), after: Arc::new(view.clone()), .. }`
and `append_event` stores `Json(Self::encode(event)?)` into `flektor_execution_events.event_json`.
`ExecutionView` serializes `timeline` in full (`Timeline` implements `Serialize` as the whole
`Vec`), so each event stores two timelines of length `T`. A search of the tree for readers of the
event's `before` field (`rg "\.before"` over `engine`, `infrastructure`, `transport`, `hosting`,
`apps`, `sdk`) finds only the construction sites and the definition rehydration loop in
`read_events` (`execution.rs`: `if let Some(before) = &mut event.before`). Readers of the
event's `after`: `restart/reuse.rs::derive_occurrences` (`after.nodes`),
`hosting/src/embedded_host.rs` and `.../control/queries.rs` (`after.timeline.last()`),
`engine/runtime/src/archive.rs` (`after.definition`), and the visibility rebuild
(`event_json -> 'after'`). `ExecutionEvent.before` is declared
`#[serde(default)] pub before: Option<Arc<ExecutionView>>`
([`engine/ports/src/ports/execution/models.rs`](../../engine/host-api/src/ports/execution/models.rs)),
so a missing value already deserializes to `None`.

### E5: the second timeline copy in `TransitionDelta::materialize`

`Timeline` is `Arc<Vec<TimelineEntry>>`
([`engine/domain/src/state/snapshot/durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs));
`push` and `extend` call `Arc::make_mut`, which deep-clones the `Vec` when the `Arc` is shared.
`TransitionDelta::materialize(&self, before: &ExecutionView)`
([`engine/ports/src/ports/execution/effects.rs`](../../engine/host-api/src/ports/execution/effects.rs))
does `let mut view = before.clone(); ... view.timeline.extend(...)`. Because the caller still owns
`before` (it is later wrapped in the event), the `Arc` is shared and the whole timeline is copied
once per commit. A first copy also happens in the engine when a transition does
`clone_snapshot(&current)` and then `next.timeline.push(...)` (for example
`engine/runtime/src/engine/suspension/decision.rs`, `execution/node/retry.rs`).

### E6: visibility cardinality query scans the scope on every commit

[`infrastructure/storage/postgres/src/visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs),
`PostgresVisibilityIndexer::append_update_on`: for every attribute declared by the workflow's
visibility schema and present on the execution, one query counts distinct values over all other
rows of `flektor_execution_index` with `attributes ? $name` plus all pending rows of
`flektor_visibility_index_updates`. The only GIN index on `attributes` is
`USING GIN (attributes jsonb_path_ops)` (`0014_execution_visibility.sql`), and PostgreSQL does not
support the key-exists `?` operator with `jsonb_path_ops`
([PostgreSQL JSON types](https://www.postgresql.org/docs/current/datatype-json.html)), so the
query is expected to read every row of the scope that carries the attribute. This was not
confirmed with `EXPLAIN`; WP5 requires it. The cardinality limit
(`MAX_VISIBILITY_CARDINALITY = 1_000`, `engine/ports/src/ports/visibility.rs`) bounds distinct
values, not scanned rows. The same function also updates one `flektor_visibility_scopes` row per
commit (`next_sequence = next_sequence + 1`), serializing commits within a scope.

## Goals and non-goals

Goals: remove `O(T)` work per commit that does not depend on the new transition (E1), remove the
clone amplification in E2, remove redundant writes (E3, E4), and remove the common-case visibility
scan (E6), all without changing what is persisted for any reader that exists today.

Non-goals: changing the in-memory or persisted `ExecutionView` shape, the `Timeline` public API,
the event schema version, or the visibility ordering contract.

## Decided exclusions

1. **Persisting events as deltas / truncating `after.timeline` (analysis: "persist event
   deltas").** The consumer inventory in E4 shows four readers of `after` that need a full view
   (timeline tail, nodes, definition, visibility rebuild source). A truncated `after` is not a
   valid `ExecutionView` (its `timeline_boundary.length` would disagree with `timeline.len()`), and
   `ExecutionReplay`/restart validate boundaries. The asymptotic term `Theta(H * T)` in stored
   event bytes therefore remains after this RFC; WP4 halves the constant by dropping `before`.
   Reopen only in a separate RFC that (a) defines `EVENT_SCHEMA_VERSION` 2 with a versioned
   reader, and (b) migrates the four readers. Record the measured bytes from B15 to size that
   work.
2. **Changing `Timeline` to avoid the first copy (E5, engine side).** `Timeline` implements
   `Deref<Target = [TimelineEntry]>` and is a public type used by `ExecutionView.timeline`; every
   persistent-structure alternative (chunked storage, `Arc<TimelineEntry>` elements) breaks that
   contract or the public API snapshots in `api/public-api/`. Not changed. WP4 removes the second
   copy only.
3. **The `flektor_visibility_scopes.next_sequence` hot row.** The per-scope sequence orders
   `flektor_visibility_index_updates` for the indexer; replacing it (database sequence, batching)
   changes gap and ordering semantics that the indexer relies on. Not changed. B16 records the
   per-scope commit throughput so a future RFC can decide with data.
4. **Avoiding the `definition_json` parse in `load_view_on`.** The definition is needed by every
   caller of the returned view. Not changed.

## Decided design

### WP1. Candidate counter on `Timeline`; guard the derivation

In `durable.rs`, add a private field to `Timeline`: `incident_candidates: usize`. An entry is a
*candidate* when `failure.behavior` or `error.behavior` is present, or when
`kind == EventKind::ExecutionSuspended && cause.is_some()` (exactly the conditions under which
`incident_type` can return `Some`, independent of `nodes`). Maintain it:

- `push` and `extend`: add 1 per candidate entry appended;
- `retain`, `update_last`, `clear`, `From<Vec<TimelineEntry>>`: recompute (the same places that
  already recompute `max_scheduling_batch_index`);
- `Default`: 0. The field is not serialized (`Serialize`/`Deserialize` are hand-written for
  `entries` only) and is ignored by `PartialEq`, which compares `entries`.

Expose `pub fn has_incident_candidates(&self) -> bool`. This is an additive public method on a
public type; regenerate API snapshots (`./scripts/sync_generated.sh --write --only api`) and
inspect the diff (only the new method). If review prefers no public addition, use
`#[doc(hidden)]`.

In `commit_mutation` change the guard to

```rust
let existing_incidents = if snapshot.incidents.is_empty()
    && transition_base.incidents.is_empty()
    && transition_base.timeline.has_incident_candidates()
```

and otherwise keep `snapshot.incidents.clone()` (empty here). When the base timeline has no
candidate the derivation provably returns an empty vector, so behavior is identical. Do not change
`derive_from_timeline` or `reconcile`.

Cost after: `O(1)` for the guard on incident-free executions; executions that have incident
candidates still derive (rare).

### WP2. Artifact reference scanning without clones

In `wiring.rs`:

```rust
pub(crate) fn collect_artifact_refs(value: &Value, references: &mut Vec<ArtifactRef>) {
    if value.as_object().is_some_and(|map| map.contains_key("artifactId"))
        && let Ok(reference) = ArtifactRef::deserialize(value)
        && reference.validate().is_ok()
    {
        references.push(reference);
        return;
    }
    ...unchanged recursion...
}

pub(crate) fn collect_artifact_refs_in_map(map: &JsonMap, references: &mut Vec<ArtifactRef>) {
    if map.contains_key("artifactId")
        && let Ok(reference) = ArtifactRef::deserialize(map)
        && reference.validate().is_ok()
    { references.push(reference); return; }
    for value in map.values() { collect_artifact_refs(value, references); }
}
```

`ArtifactRef::deserialize(&Value)` and `ArtifactRef::deserialize(&Map<String, Value>)` are
available (`serde_json` implements `Deserializer` for `&Value` and `&Map<String, Value>`; checked
in `serde_json` 1.0.150 `src/value/de.rs`), so no clone is needed. The `artifactId` key test is an
exact precondition: `ArtifactRef` requires that field, so any value that deserializes has it.
Replace `collect_artifact_refs(&Value::Object(node.output.clone()), ..)` at the three call sites
(`artifact_refs_in_snapshot`, `attach_artifact_provenance`, and the equivalent in
`offload_snapshot` if it scans) with `collect_artifact_refs_in_map(&node.output, ..)`. For
`BlobRef::from_value(&Value::Object(node.output.clone()))` in `view_has_blob_refs` and the
`offload_snapshot` loops, read `BlobRef::from_value` first (it is in `engine/ports`); if it only
needs `&Value`, add `BlobRef::from_map(&JsonMap)` with the same semantics and use it; if its
logic is a cheap key probe, replicate the probe. Keep the outputs byte-identical.

Add `use serde::Deserialize;` at the top of `wiring.rs` if absent (repository rule: imports at
module top).

### WP3. Write `definition_json` only when it changes

In `commit_delta`, choose the statement by `delta.state_migration.is_some()`:

- migration: keep the current statement (`definition_json = $3`) with
  `Self::encode(&*view.definition)?`;
- otherwise: a statement without `definition_json`, and do not call `Self::encode` on the
  definition.

Prove the precondition in code review: `delta.materialize(&before)` keeps `before`'s
`definition` `Arc` (`before.clone()`), and only the `state_migration` branch reassigns
`view.definition`. Add a PostgreSQL test (`infrastructure/storage/postgres/tests/`) asserting that
the stored `definition_json` equals the registered definition after several ordinary commits, and
equals the target definition after one state-migration commit (the existing
`migration_apply.rs` shows how to drive a migration).

### WP4. Do not persist `before`; consume `before` in `materialize`

4a. In `commit_delta`, build the event with `before: None`. Remove `Some(Arc::new(before))`.
Stores that keep events in memory (`engine/runtime/src/local/volatile/...`) keep `before:
Some(..)`: it is an `Arc` clone there, not a copy, and conformance tests there may observe it.
The read path already tolerates `None` (`if let Some(before) = &mut event.before`).

4b. Add `TransitionDelta::materialize_owned(&self, before: ExecutionView)` in
`effects.rs` with the same validations and a body that, after the checks, does
`let mut view = before;` instead of `before.clone()`. Implement `materialize` as a thin wrapper
that clones and calls `materialize_owned`, so behavior is shared. In `commit_delta` use
`delta.materialize_owned(before)` (after 4a nothing needs `before` afterwards). Because `before`
was just deserialized by `load_view_on`, its timeline `Arc` is unique and `extend` appends in
place.

The new method is public (the Postgres crate calls it). Mark `#[doc(hidden)]` and regenerate the
API snapshots.

Decision on event format: the persisted event omits `before` from now on. Older rows keep
theirs. No schema, migration or `EVENT_SCHEMA_VERSION` change; document in
[`docs/features`](../features/README.md) only if a feature guide describes events as carrying
a `before` view (search `rg -n "before" docs/features/16-runtime.md docs/features/22-observability-and-debugging.md`).

### WP5. Skip the cardinality query when the value is unchanged

In `append_update_on`, before the `for attribute in &schema.attributes` loop, read the execution's
last known attribute map once:

```sql
SELECT COALESCE(
  (SELECT payload -> 'attributes' FROM flektor_visibility_index_updates
    WHERE organization_id = $1 AND project_id = $2 AND environment = $3
      AND execution_id = $4 AND run_id = $5 AND indexed_at IS NULL
    ORDER BY sequence DESC LIMIT 1),
  (SELECT attributes FROM flektor_execution_index
    WHERE organization_id = $1 AND project_id = $2 AND environment = $3
      AND execution_id = $4 AND run_id = $5)
) AS attributes
```

Decode it into `serde_json::Map`. In the loop, `continue` when
`previous.get(&attribute.name) == Some(value)`. Rationale: the check fails only for a value that
is new to the set; a value this execution already holds is not new. The comparison is
conservative: JSONB normalizes numerics and key order, so a representation mismatch only causes
the old query to run.

Use `EXPLAIN (ANALYZE, BUFFERS)` on this lookup. If it does not use an index, add the forward-only
migration `infrastructure/storage/postgres/migrations/0046_visibility_pending_execution_idx.sql`
creating a partial index on `flektor_visibility_index_updates (organization_id, project_id,
environment, execution_id, run_id, sequence DESC) WHERE indexed_at IS NULL`, following the
checksum and registration conventions in
[`migrations.rs`](../../hosting/src/storage_postgres_implementation/migrations.rs) and the existing
`0014`/`0036` files (read them first; check the highest existing number is still 0045 and do not
renumber). The cardinality query itself and its error remain for new or changed values.

Tests (`infrastructure/storage/postgres/tests/postgres_visibility.rs`): unchanged attribute on a
second commit performs no cardinality scan (assert through behavior: set the scope's
`max_cardinality` to the current count, commit again with the same value, expect success;
previously this fails only in the over-limit case); changed value at the limit still fails with
`visibility attribute cardinality limit exceeded`; pending update takes precedence over the index
record.

## Implementation plan (ordered)

1. Confirm PERF-00 "before" files for B12-B16.
2. WP1 with unit tests in `durable.rs` (counter maintained across `push`, `extend`, `retain`,
   `update_last`, `clear`, `From<Vec>`), a test that an incident-free commit does not call
   `derive_from_timeline` (inject via a timeline with and without a candidate and assert the
   resulting `incidents`), and an equivalence test: for random timelines, guard-false implies
   `derive_from_timeline(..)` is empty.
3. WP2 with tests that nested outputs (depth 50) yield the same references as the old function
   (keep the old function in the test module as the reference).
4. WP3, WP4 with PostgreSQL tests (Docker). Run the existing `postgres_conformance.rs` and
   `postgres_job_outbox.rs`.
5. WP5 with the visibility tests.
6. Regenerate API snapshots if the additive methods remain public; run the full gate list below.
7. Record "after" measurements (PERF-00 D4).

## Test plan and commands

- Iteration: `./scripts/check.sh fast flektor-host-api`, `fast flektor-runtime`,
  `fast flektor-infrastructure-storage-postgres` (check the exact package names with
  `cargo metadata`; the Postgres crate is `flektor-infrastructure-storage-postgres`).
- Focused tests: `cargo test -p flektor-host-api --lib --locked timeline`, `cargo test -p flektor-runtime commit`,
  `cargo test -p flektor-infrastructure-storage-postgres --test postgres_conformance`
  (Docker), `--test postgres_visibility` (Docker).
- Before finishing: `./scripts/check.sh affected flektor-host-api flektor-domain flektor-ports flektor-runtime
  flektor-infrastructure-storage-postgres`, `./scripts/check.sh api`, `./scripts/check.sh
  generated` if snapshots changed, then `./scripts/check.sh`.

## Validation notes (DEV series)

Sources under `engine/domain/src` and `engine/ports/src` are compiled into `flektor-host-api`
(`#[path]`), so their unit tests run with `cargo test -p flektor-host-api --lib --locked <filter>`;
`cargo test -p flektor-domain --lib` and `-p flektor-ports --lib` run **zero** tests and are not
coverage. Until [DEV-01](RFC-DEV-01-selector-source-sharing.md) is merged, pass `flektor-host-api`
explicitly to `./scripts/check.sh affected`, because the selector does not add it for those edits. WP1 (`Timeline`, incident helpers) and WP4b (`TransitionDelta::materialize_owned`) live in those sources.

Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before (expected) | After |
| --- | --- | --- |
| B14 `incident_derivation` | `p50` grows linearly with timeline entries | flat (`k < 0.3`) on incident-free views |
| B13 `timeline_growth` | linear in `T` | still linear (first copy kept) but allocation bytes at least 40% lower with WP4b in the Postgres path |
| B12 `chain_execution` | baseline | allocation blocks lower; no `p50` regression; report and compare maximum per-process working set |
| B15 `commit_bytes` | event bytes per commit grows with `T`; `view_json` and `definition_json` rewritten | event bytes at most 55% of before at the largest size; `definition_json` unchanged across commits |
| B16 `visibility_commit` | commit latency grows with indexed executions (if the `?` scan is confirmed by `EXPLAIN`) | flat for unchanged attributes |

If the `EXPLAIN` in WP5 shows the cardinality query already uses an index and B16 is flat, mark
E6 **rejected** in this RFC's status and do not implement WP5.

### B12 Windows memory observation

The PERF-00 single-process 4,096-node chain reached a 14.96 GiB working set on a 27.66 GiB host
and did not complete. Its replacement baseline runs 16 fresh processes with 256 mapping nodes each
(257 activations per process); the maximum recorded process working set was 1,387,507,712 bytes
(1.29 GiB). This is peak process working set, not cumulative allocation bytes or live-heap
attribution.

The B12 after campaign must rerun the same 16-segment workload and record the maximum per-process
working set alongside timing and allocation results. Do not use DHAT cumulative allocation totals as
a substitute for this measure. WP4b removes only the second timeline copy in the PostgreSQL path;
it does not remove the engine-side copy excluded in E5 and does not by itself claim to reduce B12's
peak. If the after working set does not decrease, keep engine-side timeline ownership and history
representation as an explicit follow-up rather than expanding this RFC's decided scope.

### Windows implementation outcome (2026-11-16)

The Windows after campaign is recorded in [the measurement report](../analysis/measurements/2026-11-16-perf-02-windows.md). B14 is flat and B15 meets the event-byte target at size 800. B16 is flat and the previous-attribute lookup uses indexes; no migration was required. The unchanged definition_json invariant passed its PostgreSQL test.

B12 does not meet its no-regression or lower-allocation criteria: the two size-256 p50 runs rose 24.8% and 35.1%, and the same 3-warmup/5-iteration DHAT profile rose 91.48% in bytes and 91.71% in blocks. The segmented peak working set ranged from 1,387,270,144 to 1,388,716,032 bytes across the two after runs, around the 1,387,507,712-byte baseline. Keep the engine-side timeline copy and history representation as explicit follow-up work.

B13 timeline growth remains linear. The borrowed/owned WP4b probe reduces bytes by 38.11% at 10,000 entries, below the 40% target; it is an isolated materialization probe, not a measurement of the complete PostgreSQL path.

#### Validation

- scripts/check.sh docs passed: the permanent-documentation language check and 1,441 local Markdown links.
- scripts/sync_generated.sh --write --only api and scripts/check.sh api failed at D17 in flektor-assemble: an include path was outside the workspace. No API snapshot was generated.
- scripts/check.sh generated failed because the committed authoring semantic artifacts do not match the current authoring schema digest. The suggested repair, scripts/sync_generated.sh --write --only authoring,contracts, would update the committed authoringSchemaDigest; it was left untouched because that hash change is outside this RFC.
- scripts/check.sh passed the disk guard, then stopped at the same D17 SDK assembly failure before running the remaining suite.
- PostgreSQL measurement runs passed 1 test per lane and emitted three clean records each. Focused runtime, host-api, PostgreSQL visibility, migration, conformance, and benchmark test counts are in the measurement report.
- postgres_job_outbox: the lease test passed; the queue-fencing and quarantine tests failed again when run individually on Windows. They remain pending Linux reproduction.

Pending Linux validation commands:

~~~~sh
./scripts/sync_generated.sh --write --only api
./scripts/check.sh api
./scripts/check.sh generated
./scripts/check.sh
FLEKTOR_TEST_SERVICES=1 cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --test postgres_job_outbox --locked postgres_job_queue_fences_acknowledgement_and_retries -- --exact --test-threads=1
FLEKTOR_TEST_SERVICES=1 cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --test postgres_job_outbox --locked postgres_job_queue_quarantines_poison_and_bounds_crash_redelivery -- --exact --test-threads=1
~~~~

## Compatibility and contract impact

- Persisted state: `view_json` and `definition_json` content are unchanged. Events written after
  WP4 lack `before`; older and newer binaries both read both forms (`Option`, `serde(default)`).
- Public API: additive `Timeline::has_incident_candidates` and `TransitionDelta::materialize_owned`;
  regenerate and review `api/public-api/` snapshots. No existing signature changes.
- Wire/protobuf/contracts/fixtures: unchanged. A diff in `contracts/1.0.0/` means the change is
  wrong.
- PostgreSQL schema: at most one new migration (WP5), forward-only.

## Risks and mitigations

- WP1 equivalence depends on `incident_type` semantics. The candidate definition mirrors it
  exactly; the randomized equivalence test guards drift. If `incident_type` later gains a new
  trigger, the counter predicate must change with it: put both predicates next to each other with a
  shared helper `fn is_incident_candidate(entry: &TimelineEntry) -> bool` in `incident.rs`, used by
  both `Timeline` and `incident_type`'s preconditions.
- WP3: a future change that mutates the definition outside migrations would silently not persist.
  The PostgreSQL test pins today's behavior.
- WP4: external consumers of the Postgres `event_json.before` (ad-hoc SQL, dashboards) lose the
  field. State this in the commit message. No in-repository reader exists.
- WP5: the skip relies on index/pending data being current. The lookup reads both sources inside
  the commit transaction.

## Rollback

Each WP is an independent commit. WP3/WP4 only reduce what is written, so reverting restores the
previous writes; no data migration is needed. WP5's migration is forward-only: leave the index in
place on revert.

## References

- [`engine/runtime/src/engine/commit.rs`](../../engine/runtime/src/engine/commit.rs)
- [`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs)
- [`engine/domain/src/state/incident.rs`](../../engine/host-api/src/domain/state/incident.rs)
- [`engine/domain/src/state/snapshot/durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs)
- [`engine/ports/src/ports/execution/effects.rs`](../../engine/host-api/src/ports/execution/effects.rs)
- [`engine/ports/src/ports/execution/models.rs`](../../engine/host-api/src/ports/execution/models.rs)
- [`infrastructure/storage/postgres/src/execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs)
- [`infrastructure/storage/postgres/src/visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs)
- [`infrastructure/storage/postgres/migrations/0014_execution_visibility.sql`](../../hosting/src/migrations/0014_execution_visibility.sql)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
