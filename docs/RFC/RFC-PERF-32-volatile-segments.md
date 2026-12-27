# RFC PERF-32 · Run eligible pure segments in the volatile Host

**Proposed · P0 · L · Runtime and volatile store · Stateless**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

The managed stateless Host keeps execution state in memory. In the ordinary 320-node
B39 round it recorded 320 enqueues, dequeues, claims and store commits per execution.
With synthetic HTTP spacing removed, automatic-worker p50 was still 492–575 ms.
The workload includes HTTP and branches. Those figures describe the coordination volume,
not the fraction that can safely disappear.

[Completion dispatch](../../engine/runtime/src/engine/completion/policy.rs) checks
supports_delta_chain. The [port default](../../engine/host-api/src/ports/execution/store.rs)
is false. The [volatile journal](../../engine/runtime/src/local/volatile/execution/journal.rs)
implements individual commits. Setting the chain limit to 33 alone cannot activate the
PostgreSQL path here. A true capability requires atomic publication, ordered step results
and rollback of the whole group on conflict.

## Ownership and boundaries

Reuse [PERF-16](RFC-PERF-16-inline-ownership.md) frontier handling and
[existing eligibility](../../engine/core/src/application/plan/inline.rs). Preserve
[PERF-03](RFC-PERF-03-volatile-accounting.md) accounting. This proposal covers internal
activation and publication in a volatile Host. [PERF-09](RFC-PERF-09-kernel.md) covers
a different kernel. Bypassing the Host would remove obligations and invalidate the comparison.
Benchmark on a fixed [PERF-31](RFC-PERF-31-execution-window.md) window and isolate [PERF-29](RFC-PERF-29-incremental-deltas.md) independently.

## Experiment sequence

1. **First task** — Record eligible segment lengths, stop reasons and dispatch cost on
   a pure mapping line, a diamond, a wide join and B39. Inspect what a reader, hook,
   breakpoint, pause or cancellation can observe after each node. If almost all runs
   stop after one node, close for that workload.
2. Begin with one eligible successor. Reuse the worker context and local frontier while
   committing each logical step. Check the current view, control signals and runtime
   owner at every boundary. Stop before external I/O, remote work, a policy requiring
   an activation, an unresolved join or an observer requiring ordinary dispatch.
   Preserve the order of remaining jobs and never run a sibling twice.
3. Only where intermediate visibility permits it, compare atomic groups. Preflight
   memory reservations, stage effects privately and validate all revisions, claim tokens
   and duplicate identities before publication. A failure must release reservations
   and expose no partial group. If the contract requires per-step visibility, retain
   individual commits even when the dispatch optimization succeeds.
4. Bound steps, elapsed time and bytes. Yield to other executions between segments.
   Never run operators while holding a global store lock. Compare against the ordinary
   path with the same input, registry, admission and retention settings.

## Acceptance and rollback

Use [volatile tests](../../engine/runtime/src/local/volatile/tests.rs) and add failures
at every position, concurrent readers, duplicate delivery, retry, pause, cancellation,
shutdown and payload exhaustion. Compare exact revisions, timeline, node results,
effects, receipts and retained bytes after drain. Require fewer activations and the shared
threshold on eligible graphs. Protect unrelated short executions and mixed-I/O throughput.
Fall back before consuming a job. Revert the private path and keep the port default false
unless every atomic guarantee is satisfied.

## Campaign result

**REJECTED for dispatch-only B39.** At 320 nodes, 280 completions emitted no
successor jobs and only five emitted a single eligible job. Summed dispatch time
was 27.6 ms against 776 ms caller p50. Keep volatile commits individually visible.
Measure a dedicated pure chain before generalizing this result.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-32).

### Host experiment

**Reject dispatch alone.** On an 80-node pure line dispatch took 0.37 ms against 43.68
ms caller p50. The volatile store still made 80 claims at limit 33. This experiment
preserves per-step visibility.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-32).
