# RFC PERF-34 · Store immutable node outputs once

**Proposed · P1 · L · Runtime and storage · Both**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

In the 40-node durable control without chaining, increasing each HTTP response from
10 to 100 KiB raised p50 from 654–734 to 1,258 ms. Aggregate full-view SELECT time
rose from 146–171 to 419 ms. The statement updating the view and inserting the event
rose from 63–65 to 171 ms. In memory at 80 nodes the corresponding 100 KiB run took
195 ms versus 201–202 ms at 10 KiB under normal HTTP limits. Different graph sizes
and a single large-payload round make these sensitivity tests, not a cross-store ratio.

The [B39 graph](../../apps/benchmarks/benches/decision_workflow_benchmark.rs) returns
HTTP scores and delay headers at the end. Inspection may still require full envelopes.
[Node execution](../../engine/runtime/src/engine/execution/node/run.rs) selects referenced
outputs and clones the referenced maps. Sharing an output handle in the
[domain snapshot](../../engine/host-api/src/domain/state/snapshot/durable.rs) does not
prevent serializing the value again when a later revision rewrites the view.

## Ownership and dependencies

Keep [CQ-1](RFC-CQ-1-runtime-memory-ownership.md) sharing and
[PERF-27](RFC-PERF-27-postgres-json.md) encoding improvements.
This RFC owns output lifetime, resolution and retention. [PERF-33](RFC-PERF-33-operational-projection.md) owns operational lookup,
[PERF-36](RFC-PERF-36-partial-checkpoints.md) owns checkpoint reachability and [PERF-35](RFC-PERF-35-destination-budgets.md) owns request volume. Consult
[IMP-15](RFC-IMP-15-payload-protection.md) for protection boundaries. No implicit
cross-tenant deduplication or new customer key requirement.

## Experiment sequence

1. **First task** — Profile output sizes, reuse distances, fields read, bytes re-encoded
   per revision and consumers outside the planner. Compare constant and incompressible
   bodies. Separate payload transfer from JSON traversal, retained maps and storage.
2. When a provider already supports a semantically equivalent projection, benchmark
   requesting fewer fields explicitly at source. Never infer that unused expression
   fields are safe to drop. Preserve inspection, hooks, dynamic references, retries,
   evidence, compensation and replay.
3. For required large outputs, prototype a private immutable body keyed by scope,
   execution, node and output version. Compare an existing artifact path with storage
   local to the transaction. Measure lookup cost and choose the crossover empirically.
   Keep small values inline. Bound fetch concurrency and cache bytes. Avoid a remote
   fetch per field by resolving a body once for all local references.
4. Prove that every visible reference resolves to the exact authorized version.
   If a blob cannot join the database transaction, stage it before publication,
   verify integrity, track ownership and reclaim abandoned uploads after a safe horizon.
   Pin bodies for active readers, historical snapshots and unfinished compaction.

## Acceptance and rollback

Exercise a delayed reader, dynamic lookup, missing body, duplicate commit, crash between
upload and commit, retry with changed output, retention and scope isolation. Compare
canonical output, digests, replay and public errors. Charge object operations, egress,
index bytes, cleanup, cold reads and memory to the result. Require the shared threshold
on large outputs without harming small or high-reuse cases. Stop if full hydration simply
moves the cost. Retain the old representation for shadow comparison. Rehydrate and verify
before removing any reader. A persisted reference requires separate compatibility review.

## Campaign result

**BLOCKED for persisted references.** A private 40-node model stored six large
outputs once and checked lookup equality. At 100 KiB the current-view and body
WAL fell 41.0% with repeated padding and 95.2% with seeded random padding.
Require transactional publication, pinned versions and recovery measurements
before selecting a representation.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-34).

### Host experiment

**Reject eager hydration.** Separate versioned output storage saved 87.5% WAL on 100 KiB
seeded responses but regressed p50 by 5.3%. Repeated 10 KiB responses regressed by
23.3%. Require selective reads and safe retention.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-34).
