# RFC IMP-10 · Measure the cost of detaching shared execution state

**Proposed · P1 · M · Runtime and benchmarks**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PERF-A01](../analysis/performance-and-scalability.md)

## Problem and evidence

The [B39 baseline](../../scripts/config/perf-gates.json) records 155.78 MB and 3,689.39 MB cumulatively allocated at 40 and 320 nodes. The [completion path](../../engine/runtime/src/engine/transition.rs) mutates a cloned view. Container copies can grow with prior history even though output values are shared. [CQ-1](RFC-CQ-1-runtime-memory-ownership.md) already removed other copies.

## Starting point

**First task** — Reproduce the sequential decision_stages cells at 40, 80, 160 and 320 nodes with 10,240-byte responses. Record workload digests, build and allocator before attributing any fraction.

**Dependencies** — None.

## Proposal

1. In a measurement-only build count actual first-write detachments and prior element counts separately for the node map, timeline entries and JSON state. Do not count a shared handle clone as a deep copy. Measure probe overhead against an untouched binary.
2. Hold graph shape constant while changing response size, then vary node count at fixed payload. Separate allocated bytes, allocation count, peak live heap, CPU, latency and memory after drain. Use the [paired protocol](RFC-PERF-second-round.md).
3. Only if a material component is isolated, compare one private prototype at a time. Preserve old views while a reader holds a snapshot. Submit a separate design before changing a public snapshot type.

## Acceptance and evidence

Report per-cell samples, median, spread and the log ratio between endpoints. Include a small graph control and a failure path. Compare canonical views, transition deltas, replay and compensation with the baseline. Reject the layout change if CPU or bytes stay within noise, small graphs regress materially or outputs differ. A negative result closes the experiment.

## Compatibility and rollback

No gate reset, public type change or persisted migration in this RFC. Discard probes and prototypes after measurement. Preserve [PERF-02](RFC-PERF-02-transition-state.md) decisions on planner caching.
