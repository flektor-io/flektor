# RFC PERF-22: State-store mutations whose cost does not depend on scope size

**Status:** Complete with limitations (2026-12-15). WP1 to WP4 are implemented for the volatile and
PostgreSQL stores and meet both acceptance criteria: volatile updates per second at 10,000 in flight
are within 1.3× of the 0-in-flight rate (121,149 against 156,606 with one worker, from 366 before),
and the PostgreSQL loss between 0 and 10,000 in flight falls from 84% to 38% with one worker. WP5
(remote adapter) is not implemented because it needs a new peer capability and a serialized response
that nothing in the repository can test, and the Loom model of the volatile revision bookkeeping was
replaced by a concurrent test. Exact-SHA CI is pending. See the
[WP2 to WP4 record](../analysis/measurements/2026-12-15-perf-22-wp2-wp4-touched-mutation.md).

**Priority:** **P1.** This is the largest measured concurrency limit: tenant admission and release
slow down in proportion to the organization's in-flight executions.

**Owners:** `engine/host-api/src/ports/state.rs` and `engine/host-api/src/domain/state/kv/durable.rs`
(`StateStorePort`, `StateCommit`), `engine/runtime/src/local/volatile/state.rs`
(`VolatileStateStore`), `hosting/src/storage_postgres_implementation/state.rs` (PostgreSQL state
store), `engine/runtime/src/adapters/remote/state.rs` (remote adapter). The Contracts owner reviews
the port change; the Host owner reviews the PostgreSQL change.

**Source analysis:** [How execution cost scales with workflow size and concurrent executions](../analysis/workflow-and-concurrency-scaling.md),
finding C1.

**Code baseline:** `35ba18dd8` (2026-12-14). Recheck symbols before implementation.

**Dependencies:** [PERF-20](RFC-PERF-20-tenant-flow-control-record-layout.md) (split layout and its
benchmark); [feature 24](../features/24-versioning-compatibility-and-contracts.md), because
`StateCommit` is public and serialized; [PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md)
for PostgreSQL statement cost; [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md) Loom models
for the volatile lock change.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), feature 24, the state-store section of the architecture guide, and
every `StateStorePort` implementation. Mutation atomicity, compare-and-set semantics, revisions, and
error codes must not change. Measure with the PERF-20 benchmark before and after on one host.

## Summary

`StateStorePort::apply` returns a `StateCommit` holding every entry of the mutated scope. To build
it, the volatile store clones the scope's map under its global mutex and takes the maximum revision by
iterating it, and the PostgreSQL store reads every row of the scope in the transaction that holds the
scope row lock. Since PERF-20, tenant flow control keeps one marker per in-flight execution in one
scope per organization, so each admission and release costs O(F) for F executions in flight even
though it writes about 250 bytes. The PERF-20 split-layout record shows volatile updates per second
falling from about 99,000 to 1,079 between 0 and 10,000 in flight with one worker, and PostgreSQL
from about 250 to 52.

## Evidence (verified in source, 2026-12-14)

- `VolatileStateStore::apply_mutation` ends with `entries.get(&scope).cloned()` and a `max()` over
  the cloned entries' revisions, while holding the store-wide `entries` mutex.
- The PostgreSQL `apply` inserts and locks the scope row with `SELECT ... FOR UPDATE`, applies the
  operations, then calls `entries_on`, which selects and decodes every entry of the scope.
- The remote adapter applies the mutation and then calls `load_state` with eager hydration to
  rebuild the full commit.
- Tenant flow control (`engine/runtime/src/adapters/flow_control/tenant.rs`) and author flow control
  (`flow_control.rs`) call `apply` and do not read `StateCommit::entries`. Entity, ETL, and CDC
  callers construct or consume `StateCommit` and must be inventoried in WP1.

## Goals and non-goals

Goals:

- Tenant admission and release cost independent of F on the volatile and PostgreSQL stores.
- No change to atomicity, compare-and-set behavior, revision numbering, or error codes.

Non-goals:

- Changing the PERF-20 layout or quota semantics.
- Per-key revisions as a contract change; the scope revision stays.

## Decided design

### WP1. Consumer inventory and baseline

List every caller that reads `StateCommit::entries` and every implementation of `apply`. Record the
PERF-20 benchmark at 0, 1,000, and 10,000 in flight with 1, 4, 16, and 64 workers on both stores,
and a profile of `apply` at 10,000 in flight.

**Done 2026-12-15** with 5-second cells and two rounds, a shorter campaign than the PERF-20
records. Volatile updates per second fall from 94,216 to 827 between 0 and 10,000 in flight with
one worker, PostgreSQL from 475 to 65, and no production caller reads the returned scope. See the
[WP1 record](../analysis/measurements/2026-12-15-perf-22-wp1-state-mutation-baseline.md). The
profile of `apply` at 10,000 in flight is not recorded; the cost shows in the throughput curve and
in the source (a scope clone under the store mutex, a full-scope `SELECT`).

### WP2. A mutation result without the full scope

Add a doc-hidden, additive port method, for example `apply_touched`, that returns the scope revision
and only the entries the mutation wrote or deleted. Its default calls `apply` and filters, so
existing adapters keep working. Flow control and other callers that do not read the full scope move
to it. `apply` and `StateCommit` keep their current meaning, so no published type changes; a
feature 24 note records the new method.

**Done 2026-12-15.** `StateStorePort::apply_touched` is doc-hidden and additive; its default calls
`apply` and projects the commit onto the keys the mutation touched (`StateTouched::from_commit`).
The tenant and author flow-control stores, the tenant operator authorization and egress policy
stores, and STATE node writes call it. `apply`, `StateCommit`, revisions, and error codes are
unchanged, and the public API snapshots match without a change. Feature 24 records the method.

### WP3. Volatile store

Keep the maximum revision per scope next to its entries, updated by each commit, and build the
touched-entries result from the batch. The scope map is no longer cloned on `apply_touched`.

**Done 2026-12-15.** Each scope keeps a count of its entries by revision next to the entries, so
the scope revision (the maximum entry revision, which can fall after a clear) is read without a
scan, and the mutation's own batch gives the touched set. `apply` keeps the full-scope result.

### WP4. PostgreSQL store

`apply_touched` returns the rows written by the mutation (with `RETURNING`) and the scope revision
it already holds, and skips `entries_on`. Measure whether the scope row lock remains the limit at 64
workers; if it does, propose per-key locking as a separate WP with its own compatibility review.

**Done 2026-12-15.** `apply_touched` skips `entries_on` and reads only the rows of the keys written,
with one `key_json = ANY(...)` query inside the same transaction that holds the scope row lock; the
scope revision is the counter it already holds. The scope row lock was not measured apart from
shard collisions, so no per-key locking package is proposed.

### WP5. Remote adapter

Return the touched entries from the remote `apply` response when the peer supports it, and fall back
to the current load otherwise.

**Not implemented 2026-12-15.** The remote adapter would need a new port-bridge capability and a
serialized response for the touched entries. The repository holds the client side only (the peer
is external), and the remote state store is not part of the measured tenant flow-control path, so
shipping the client half would add a contract that nothing in the repository can test. The adapter
keeps the default projection, which still reloads the scope. Start this package when a peer
implements the capability; feature 24 review applies.

## Validation

- PERF-20 benchmark before and after; acceptance: updates per second at 10,000 in flight within 2× of
  the 0-in-flight rate on the volatile store, and the PostgreSQL slope reduced by at least half.
- Existing state-store, flow-control, entity, ETL, and CDC tests pass unchanged.
- New tests: `apply_touched` and `apply` agree on revision and on the touched entries for random
  mutation sequences (1,000 seeds) on the volatile and PostgreSQL stores; a Loom model for the
  volatile revision bookkeeping.
- `./scripts/check.sh affected flektor-contracts flektor-runtime flektor-host`, the `api` suite, and
  the full check.

## Compatibility and performance impact

Additive, doc-hidden port method; no serialized type, protocol field, or error code changes. The
public API baseline gains one method if the port is public in the baseline.

## Risks and mitigations

- **A caller that needs the full scope moves by mistake.** WP1's inventory decides each caller; the
  default implementation keeps old behavior.
- **Stale revision bookkeeping.** Seeded agreement tests compare against the full recomputation.

## Rollback

Callers switch back to `apply`; the new method can stay unused.

## References

- [Scaling analysis](../analysis/workflow-and-concurrency-scaling.md)
- [PERF-20 split layout record](../analysis/measurements/2026-12-13-perf-20-wp2-split-tenant-layout.md)
- [PERF-20](RFC-PERF-20-tenant-flow-control-record-layout.md)
