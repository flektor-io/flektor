# RFC PERF-00 · Performance review and experiment plan for Flektor

**Proposed · Cross-component review · Source baseline `f7cc41135f87f3d1367f338f17684fb0dcea6b2e`**

## Decision requested

Start by measuring repeated work per committed graph transition and per released execution.
A long chain can repeatedly visit earlier outputs during planning, persistence and byte
accounting. A stream of short runs can instead pay for unrelated retained executions.
Separate these populations before choosing an optimization. The priorities below reflect
source evidence and breadth of exposure. No timings, speedups or production bottlenecks
are asserted. All instrumentation and implementation steps are future work.

## Reference path

1. [Rust session](../../sdk/rust/src/client/session.rs) implements `run_with_options` as
   start followed by result. [Host public benchmark](../../apps/benchmarks/benches/host_public_benchmark.rs)
   registers a definition once and calls `host.run` by workflow ID. A run with inline
   authoring takes additional resolution work in [Control](../../hosting/src/embedded_host/control/execution.rs).
2. Control negotiates feature decisions, handles execution identity and idempotency, checks
   pending cleanup, reserves admission and starts the selected registration. Keyless
   preview copies inside cleanup checks are conditional. [Host setup](../../hosting/src/embedded_host.rs)
   may serve a newly built runtime before using the read handle.
3. [The read handle](../../hosting/src/host/product/read_handle.rs) selects registry or
   loaded-definition paths. [Worker start](../../engine/runtime/src/worker/loop/start.rs)
   reaches [Runtime wiring](../../engine/runtime/src/engine/wiring.rs). Graph registrations
   enter graph execution. Extensions follow their owner. Compilation and validation caches
   already exist. Measure cold and warm execution separately.
4. [Completion dispatch](../../engine/runtime/src/engine/completion/policy.rs) distinguishes
   plain and chained work. [Reduction](../../engine/runtime/src/transition.rs) restores Core
   state, advances the graph and produces the next snapshot and effects. Count actual queue
   selections and commits rather than inferring one of each per node.
5. [Volatile journal](../../engine/runtime/src/local/volatile/execution/journal.rs) maintains
   execution views and retained bytes. Stateless here means process-local execution with
   the indicated volatile adapters. It still has admission limits, journal transitions,
   pending work and live obligations.
6. [Terminal monitoring](../../hosting/src/embedded_host/terminal_monitor.rs) resolves output,
   optionally audits, delivers or discards the result and handles release. Measure caller
   latency through delivery separately from the time until resources become reusable.

## Priorities and discriminating experiments

| Order | RFC | Variable to change while holding others fixed | Signal |
| --- | --- | --- | --- |
| 1 | [02 · Transition state](RFC-PERF-02-transition-state.md) | Prior outputs at fixed frontier | JSON copied and status visits per completion |
| 1 | [03 · Volatile accounting](RFC-PERF-03-volatile-accounting.md) | Unchanged input at fixed mutation size | Bytes traversed per commit |
| 1 | [08 · Cleanup](RFC-PERF-08-cleanup.md) | Unrelated live executions at fixed family size | Entry locks per release |
| 2 | [01 · Registered start](RFC-PERF-01-registered-start.md) | Definition size at fixed run input | Copies before receipt |
| 2 | [04 · Readiness](RFC-PERF-04-readiness.md) | Graph width and predecessor order | Empty words and formula leaves visited |
| 2 | [05 · Trace capture](RFC-PERF-05-trace-capture.md) | Policy and attempt count | Definition comparisons and temporary bytes |
| 2 | [07 · Terminal delivery](RFC-PERF-07-terminal-delivery.md) | Retention capacity and audit independently | Lock time and resolver calls |
| 3 | [06 · Timer selection](RFC-PERF-06-timer-selection.md) | Due backlog at fixed batch size | Sorted keys per delivery |
| Separate | [09 · Kernel](RFC-PERF-09-kernel.md) | Outstanding calls | Repeated input serialization |
| Separate | [10 · DataFrame](RFC-PERF-10-dataframe.md) | Schema width at fixed row count | Column comparisons |
| Separate | [11 · Worker queues](RFC-PERF-11-worker-queues.md) | Buffered depth | CPU and retained heap after drain |
| Separate | [12 · Recovery pages](RFC-PERF-12-batch-pagination.md) | Offset at fixed page size | Rows visited and buffers |

For a short synchronous mapping workflow, start with 01 and 07 alongside the cleanup
control. For long graphs with capture enabled, advance 05 to the first group. For waits
and retries isolate 06. Do not add projected savings from overlapping experiments.

## Measurement protocol

Use the existing public benchmark's `stateless_load` lane without allocation profiling
and `stateless_alloc` for a separate profiled execution. The accepted matrix is 10, 20
and 40 nodes crossed with 1024 and 65536 payload bytes. The fixture embeds the payload
in the first mapping, forwards it through subsequent outputs and ends with `core.end`.
The submitted event is empty. Increasing payload therefore changes definition, intermediate
data and result together. It cannot isolate input decoding or attribute a change to a
single layer. Larger graphs and independent input, output and topology variations in
the companion RFCs require new fixtures.

Record SHA, tree digest, build profile, features, machine, concurrency, offered rate,
limits, retention, tracing and audit configuration. Use identical seeds and alternate
baseline and candidate order across at least five independent pairs. Separate startup,
warm steady state, saturation and drain. Run long enough to cross several retention
windows or force capacity eviction in a controlled fixture. Report completed throughput,
rejections, timeouts, p50/p95/p99, CPU, allocated bytes, peak and post-drain memory,
plus each RFC's work counters. Keep payloads and execution IDs out of metric labels.

For each doubling report work(2n)/work(n) with raw counts. A ratio near four warrants
checking for a quadratic term. Confirm the branch and counter before attributing cause.
Compare one change at a time, then combine 02 and 03 to expose residual full traversals.
Use the [repository validation lanes](../../scripts/README.md) and the existing
[CQ-1 measurements](RFC-CQ-1-runtime-memory-ownership.md) as complementary evidence.
A microbenchmark alone cannot establish a public Host improvement.

## Release rule

Require exact output, errors, ordered effects, audit bytes, cancellation, limits and replay
where applicable. Require the proposed work counter to improve and the relevant latency,
throughput or memory benefit to exceed measured baseline variation. Report all failed runs
and fallback rates. If a gain disappears under realistic load or shifts cost to another
phase, retain the existing implementation. No RFC here authorizes changing public APIs,
persisted formats, security checks or durability guarantees.
