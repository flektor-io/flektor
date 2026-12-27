# RFC PERF-36 · Bound recovery with partial checkpoints and compaction

**Proposed · P1 · L · Host PostgreSQL · Durable**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

[PERF-17](RFC-PERF-17-durable-journal.md) already stores journal patches. Its historical
160-step synthetic variable workload at 16 KiB reduced journal bytes from 211.7 to
2.8 MB and WAL from 459 to 236 MB. That study left the current view rewrite intact.
In the separate B39 experiment at 80 nodes, chain limit 33 still produced 80 updates
and 1.85–1.87 MB of WAL from the update and event statement per execution. These
measurements concern different workloads. Neither establishes the benefit of compaction.

Let B(i) be the bytes of a complete view at revision i. Rewriting the current view costs
the sum of B(i). If each step adds a constant amount, the sum grows quadratically.
Full checkpoints every fixed k steps reduce the coefficient but retain quadratic growth.
Geometric spacing bounds the sum for linearly growing views but can leave a long replay
tail. Repeated full manifests listing all fragments can reproduce the original cost.

## Dependencies and boundaries

Measure residual write amplification after [PERF-30](RFC-PERF-30-chain-persistence.md). Establish [PERF-33](RFC-PERF-33-operational-projection.md) or equivalent bounded
coordination reads before replacing a hot document. Agree output retention with [PERF-34](RFC-PERF-34-output-ownership.md).
Keep [PERF-24](RFC-PERF-24-replay-memory.md) replay bounds. Respect
[STORAGE-03](RFC-STORAGE-03-clean-baseline.md) and
[STORAGE-04](RFC-STORAGE-04-optional-capabilities.md). This work owns reconstruction
and compaction. It does not change the meaning or ordering of user-visible events.

## Experiment sequence

1. **First task** — Replay a captured synthetic delta stream from the
   [journal](../../hosting/src/storage_postgres_implementation/journal.rs) into an
   offline model. Compare current writes, fixed intervals, geometric intervals and
   dirty fragments for append-only, hot-key, wide-update and incompressible payloads.
   Include metadata, indexes, WAL, stale generations and read amplification.
2. Define a checkpoint by execution, revision, verified patch boundary and versioned
   fragment references. Rewrite only changed fragments. Bound reconstruction by both
   outstanding bytes and measured cold recovery time. Fall back to a complete image
   when most fragments change. Avoid repeatedly copying an ever-growing directory.
3. Build a shadow reader. Start at the latest verified compatible generation and apply
   ordered patches through the requested revision. Reject gaps or mismatches. Compare
   every cut with [existing recovery](../../hosting/src/storage_postgres_implementation/execution.rs).
4. Publish a new generation atomically after verification. Fence competing compactors.
   Protect live readers, receipts, audit retention and referenced outputs before reclaiming
   obsolete data. Rate-limit background work and stop it under foreground pressure.

## Acceptance and rollback

Crash before and after publication and during reclamation. Test old readers, mixed writers,
duplicate replay, interrupted migration, cold restart, two Hosts and retained historical
reads. Require identical canonical state and ordered event results. Meet the shared
resource threshold including compaction cost, with explicit recovery time, storage,
CPU and foreground p99 budgets. Reject a smaller journal that makes restarts unbounded.

Keep the original reader and source data throughout the experiment. Disable compaction
first, then switch back to verified complete views. Require a separate migration plan
and [DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md) evidence before any destructive cleanup.

## Campaign result

**BLOCKED for compaction.** Keeping every event and appending dirty fragments
in a logged 80-node model reduced WAL from 1.81 to 0.34 MB. Independent JSON
reconstruction showed small differences in executionDurationMs. Require native
equivalence, bounded cold recovery and safe reclamation before changing readers.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-36).

### Host experiment

**Blocked for durable publication.** A temporary fragment reader matched 246 native
views. Sequential compaction preserved all 240 tested suffixes. Crash publication,
missing generations and reclamation under concurrent readers remain open.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-36).
