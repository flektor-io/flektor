# Performance and workflow size (5, 20)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Eight times the nodes correspond to 23.68 times the cumulative allocated bytes in the checked-in workload. Shared output values still leave growing containers to copy on each completion. Measure their separate contributions before changing state representation.

## Scope and method

Reviewed PERF-00 through PERF-28 dispositions, CQ-1 measurements, benchmark driver, gate and mutation path with Get-Content and rg. Recomputed ratios from `scripts/config/perf-gates.json:4` through line 52. No new timing run. Get-PSDrive C returned 56,127,528,960 free bytes, leaving little build space above the requested reserve.

| Nodes | MB allocated per execution (decimal) | MB per node | Million blocks |
|---:|---:|---:|---:|
|40|155.78|3.89|0.887|
|80|410.40|5.13|2.507|
|160|1194.06|7.46|7.623|
|320|3689.39|11.53|23.979|

`apps/benchmarks/benches/decision_workflow_benchmark.rs:2949` marks the stage report sequential. Fifty samples, five warmups, two rounds, 10,240 response bytes. Endpoint exponent log(23.68)/log(8) ≈ 1.522. This is a finite-range descriptor. Freed memory counts repeatedly. Neither resident memory nor a concurrency limit follows from the table.

## What works well

The gate checks workload identity, individual cells and slope (`apps/benchmarks/scripts/check_allocation_gate.py:183`–211). Output maps are shared. [PERF-14](../RFC/RFC-PERF-14-planner-inputs.md) already tested event padding. [PERF-10](../RFC/RFC-PERF-10-dataframe.md) addresses wide DataFrames. SQL streaming has a separate size sweep (`apps/benchmarks/README.md:456`).

## Findings

### PERF-A01 Growing snapshot containers still incur repeated full copies

P1 · Confirmed mechanism · M for attribution · High compatibility risk for a layout change.

`engine/runtime/src/transition.rs:235` calls into_snapshot. In `engine/runtime/src/engine/transition.rs:239`–247 the old view survives a clone, then timeline and state are mutated. Line 270 inserts a node and 329–330 extend history. In `engine/host-api/src/domain/state/snapshot/durable.rs:774`–780 nodes wrap a BTreeMap and timeline wraps another shared vector (567–568). First writes detach via `engine/host-api/src/domain/state/snapshot/copy_on_write.rs:54` and durable.rs 895 and 594. The output itself is Arc-backed at 1115.

For one new completed node and a constant number of new history entries per step, copying k prior entries at step k sums to n(n−1)/2 for each growing container. This explains a superlinear component even with tiny responses. Subsequent writes to a unique container need no second detach. [CQ-1](../RFC/RFC-CQ-1-runtime-memory-ownership.md) lines 481–503 sampled both sources and already removed two other name copies. Those historical fractions concern names alone. Dominance in current total bytes remains unknown.

Count entries detached separately at the two writes, alongside peak live bytes and CPU. Run paired B39 sizes above with fixed responses, then vary response size at fixed n. Reject a container redesign if reducing copies fails to move CPU or allocated bytes beyond run spread. Compare canonical views, replay and compensation before adopting any internal change.

### PERF-A02 The allocation gate cannot detect a concurrency cliff

P2 · Confirmed coverage limit · S for an experiment · No compatibility change.

The gate compares only blocks and bytes. Even a doubling of queue wait at unchanged allocations would pass. The 320-node historical experiment in [PERF-13](../RFC/RFC-PERF-13-timeline-facts.md) reduced CPU while median latency barely moved. Its platform and allocation totals differ from this gate.

Repeat a fixed graph at one worker, pool capacity and twice capacity. Record outstanding work, lock wait versus hold time, stream credit stalls with a slow consumer, CPU, peak live heap, p95 and drain time. Concurrent views can overlap in memory even if allocation per execution stays flat. For PostgreSQL also count pool wait, WAL and updated view bytes separately from retained patches. Rewriting a view growing by b bytes per step implies order b·n² cumulative input to encoding even when retained history is compact. See [CI-A02](ci-and-documentation-accuracy.md).

Use wide and narrow DataFrame cases as separate controls. Isolate fresh versus reused Wasm instances before attributing startup to execution. The kernel comparison explicitly excludes the TypeScript/Wasm boundary (`apps/benchmarks/README.md:551`). These are gaps in the selected evidence, not claims of measured contention or missing benchmarks everywhere.

## Already decided or rejected

[PERF-17](../RFC/RFC-PERF-17-durable-journal.md) lines 110–120 retain current-view writes for dependent readers. Preserve PERF-02's decision against a planner cache and PERF-11's decision against queue changes. [PERF-28](../RFC/RFC-PERF-28-maximum-throughput-baseline.md) remains proposed. Use its campaign for PERF-A02.

## Open questions

Which worker count, pool size and payload distribution represent the first deployment?
