# RFC PERF-33 · Separate coordination reads from historical state

**Proposed · P1 · L · Host PostgreSQL · Durable**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

At 80 nodes in B39, the ordinary durable path issued roughly 282 full-view SELECTs per
execution. Even with chains enabled it issued about 195. The claim projection itself
returns a subset and is counted separately. Its aggregate SQL duration increased with
chaining while end-to-end time fell. This may include row-lock waits. A narrower JSON
document cannot fix writer contention by itself.

[lock_claimable_on](../../hosting/src/storage_postgres_implementation/storage.rs) locks
the execution row and extracts node status, pending invocations and stream facts from
view_json. A result with few columns may still traverse a growing document.
[Claim handling](../../engine/runtime/src/engine/lifecycle/start.rs) can reload the full
view after a revision change. With 40 nodes, increasing HTTP replies from 10 to 100 KiB
grew the average final view text from roughly 161 to 714 kB.

## Ownership and prerequisites

[PERF-18](RFC-PERF-18-delivery-projection.md) already narrows delivery reads.
[PERF-19](RFC-PERF-19-terminal-waits.md) addresses waiter polling and
[PERF-25](RFC-PERF-25-definition-transfer.md) handles known definitions. Retain those
paths. Measure after [PERF-30](RFC-PERF-30-chain-persistence.md) and a fixed [PERF-31](RFC-PERF-31-execution-window.md) configuration. This RFC owns coordination
predicates only. [PERF-34](RFC-PERF-34-output-ownership.md) owns output bodies and [PERF-36](RFC-PERF-36-partial-checkpoints.md) owns historical reconstruction.
Respect [STORAGE-01](RFC-STORAGE-01-table-consolidation.md) and
[STORAGE-02](RFC-STORAGE-02-schema-modules.md) before proposing any schema.

## Experiment sequence

1. **First task** — Inventory every query and writer touching the current view across
   claims, delivery, control, deployment, visibility and timers. For each field list
   its source, invalidation event, lock order, required freshness and behavior when absent.
   Profile pool acquisition, row waits, network transfer, JSON decoding and TOAST reads
   separately. Stop if reducing document access cannot move the critical path.
2. Build a shadow projection in a disposable database. Keep execution identity, revision
   and lifecycle facts bounded. Store changing node and invocation facts by key when
   cardinality demands it. Do not move an entire pending map into another hot column.
   Compare sparse indexed lookups against the current implementation at fixed width
   and increasing payload size.
3. Derive rows from the same accepted delta inside the same transaction. Require a
   matching revision. On a missing projection use an authoritative read or reject stale
   work. Preserve evaluation after a row-lock wait. A join evaluated before a competing
   writer commits can incorrectly accept a cancelled invocation.
4. Shadow-read first. Specify backfill, dual-write cost, mixed-version writers, drift
   repair and removal separately. Avoid making coordination reconstruct the journal.

## Acceptance and rollback

Race claims against pause, stream termination, cancellation, migration and lease expiry
on two Hosts. Compare decisions, typed errors, visibility order and replay. Measure bytes,
buffer reads, p95, CPU, WAL, index growth and vacuum at fixed throughput. Require a bounded
coordination read and the shared threshold after charging additional writes. Disable the
new reader first and retain the current document until rollback and version compatibility
are proven. No public schema or storage migration is authorized by this proposal.

## Campaign result

**BLOCKED for a new schema.** Exporting revision and status for seven executions
took 90 bytes from either the existing columns or a separate shadow table. Neither
projection contains sufficient facts for a claim. Isolate lock waits and test
transactional invalidation before adding more writes.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-33).

### Host experiment

**Reject full projection regeneration.** Generating a smaller JSONB column reduced
process CPU by 19.5% on the 80-node chain but increased WAL by 18.4% and space by 29.1%.
Investigate sparse updates only.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-33).
