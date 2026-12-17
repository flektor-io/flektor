# RFC PERF-17: Independent Flektor Kernel performance and optimization

**Status:** In progress 2026-12-16. SDK-10 is implemented, so work started with a Rust-only slice of
WP1 to WP4: `cargo run --release -p flektor-core --features kernel --example kernel_benchmark`
(4.8 s wall time) with a recorded baseline and one accepted optimization, which gives the kernel
run 20–28% less time at 50 to 200 nodes
([record](../analysis/measurements/2026-12-16-perf-17-kernel-short-suite.md)). The isolation gate (native and `kernel-bindings` Wasm graphs allow only `flektor-core`,
`flektor-contracts` and `flektor-plugin-sdk`), the stale-artifact and wrong-result checks, and
`./scripts/check.sh kernel-suite` are implemented. `kernel_allocation_benchmark` adds allocation counts per run (the snapshot change removes 31% of
the blocks and 41% of the bytes at 200 nodes). The Wasm lane runs through
`apps/benchmarks/scripts/kernel_wasm_benchmark.mjs` on the packaged module built with `wasm-opt` 133
(1.4 to 3.4 times the native run time, falling with size) and the packaged kernel passes its 73 shared
conformance cases. Not done: retained memory after disposal and CPU time, and a gate on the Wasm figures
(the RFC sets no threshold).

**Priority:** **P4 (lowest)**. The owner deferred this RFC on 2026-12-04 until all other RFC work is
complete. It still depends on the SDK-10 prototype running as an external Rust and Wasm consumer.

**Owners:** `engine/core/src/kernel` (the `flektor-core` `kernel` feature) and the shared planner
and expression owners; `sdk/typescript/packages/kernel` and its Wasm build; benchmark tooling
under `apps/benchmarks`; [measurement records](../analysis/measurements/README.md). The kernel,
SDK, and performance owners review the work.

**Dependencies:** [SDK-10](RFC-SDK-10-flektor-kernel.md) for the implementation, public package
and supported profile; [PERF-00](RFC-PERF-00-measurement-baseline.md) for measurement records;
[PERF-14](RFC-PERF-14-hardware-independent-regression-gates.md) for future allocation and scaling
gates; [PERF-07](RFC-PERF-07-distribution-footprint.md) for artifact size conventions.

## Summary

Measure and improve Flektor Kernel as an independently consumed workflow library. The short suite
builds and tests only the kernel and necessary shared dependencies, not the full Host, SDK, or
workspace test suite. It runs fixed, verified local workloads in Rust and TypeScript/Wasm without
network, storage, or external services. The target is at most five minutes for the entire short
measurement suite on a documented reference machine, excluding the initial build and optional deep
profiling. Record an overrun as a target miss, not a pass.

SDK-10 is implemented as the `kernel` feature of `flektor-core` (2026-12-07 reconciliation); there
is no standalone Rust kernel package. This RFC specifies the measurement work; all timing targets
are unmeasured.

## Goals and non-goals

Goals:

- Establish reproducible Rust and TypeScript/Wasm baselines through the independently packaged
  public interfaces, with compilation, execution, handler, and language-boundary costs separated.
- Analyze algorithmic complexity and measured growth with workflow size, edges, payload size, and
  concurrent executions. Identify meaningful CPU, allocation, and retained-memory costs.
- Evaluate individual optimizations with matched before/after evidence, correctness checks, and
  explicit tradeoffs. Do not assume extra parallelism, shared ownership, or caching is beneficial.
- Make a short local development cycle available independently of Host builds and integration tests;
  retain SDK-10's Host conformance and full validation as separate acceptance obligations.

Non-goals:

- Implementing SDK-10, external I/O, a Host comparison in the short suite, or a new workflow format.
- Promising a latency, throughput, allocation, or CPU improvement before measuring it.
- Enforcing absolute wall-time thresholds on shared CI or replacing the required full checks.
- Requiring that shared workspace source be duplicated or that Cargo compile zero dependencies.

## Decided design

### WP1. Independent builds and benchmark consumers

Provide one documented entry point for the short suite, with separate build and execution phases.
Build the `flektor-core` kernel feature and Wasm package from current source, and then build
external benchmark consumers against those artifacts and their public APIs. Validate artifact
freshness before each run; stale or missing artifacts fail rather than silently falling back to a
full SDK or a prior build. Record packaging and build time separately from benchmark execution.

The build and kernel-only tests may compile the kernel, its actual shared implementation and
necessary external dependencies. They must not compile `flektor-runtime`, Host, the full Rust SDK,
connectors, native service binaries, or unrelated benchmark targets. Verify the actual Cargo and
Wasm build graphs, including build scripts and features, and preserve the evidence in the measurement
record. SDK-10 builds the kernel Wasm from `flektor-core` with `decimal,kernel-bindings`, without
the SDK; verify that graph rather than assuming it. Do not duplicate shared semantics to obtain
isolation. Provide kernel-only Rust and TypeScript test commands and
confirm they run nonzero relevant tests without starting Host conformance.

The existing `flektor-app-benchmarks` defaults to the graph SDK and is not itself proof of isolation.
A dedicated consumer or narrowly scoped benchmark target must be independently buildable. The short
suite may reuse workload descriptions and report conventions without pulling in its default features.

### WP2. Short workload matrix

Use fixed, versioned fixtures with deterministic inputs, fixed operation catalogs, immediate local
handlers, and expected outputs and statuses. Assert correctness outside timed sections and for every
measured batch. Identify the first public kernel version and profile that accepts each fixture; do not
invent an unsupported graph. Retain workload digests and node, edge, and payload dimensions in output.

| Lane | Workload | Measurement boundaries |
| --- | --- | --- |
| Compile | Chain and branching definitions with 10, 50, and 200 nodes | Parsing, validation, and compilation only; fresh definition per sample |
| Chain | Same sizes, compiled definition reused | Start through completion with pure nodes |
| Branch and join | 10, 50, and 200 nodes, with recorded edge counts and bounded fan-out | Ready-node processing and completion; fixed completion order |
| Expressions and JSON | Representative mappings with 1 KiB, 10 KiB, and 100 KiB input | Evaluation and output, including documented copies |
| Application operations | Definitions with deterministic immediate handlers | Kernel step protocol separately from the convenience runner and handler dispatch |
| Concurrent runs | 1, 2, 4, and 8 independent runs on the same compiled definition | Elapsed time, throughput, and CPU where available; record executor and worker count |
| TypeScript boundary | Same compatible fixtures and payloads | Wasm initialization, JSON conversion/crossing, and warmed end-to-end runs separately |

The short suite runs Rust and TypeScript lanes on the same reference machine. A synthetic immediate
handler is not a measurement of an actual HTTP or database operation. Separate setup, warmup,
compilation, and run-time samples. Measure Wasm initialization separately; do not describe a
JavaScript heap measurement as total Wasm or Rust memory. Use a valid supported Node version and
record its exact version. An optional expanded diagnostic suite may add browser, platform, workload,
concurrency, or profiler cases without extending the required short suite.

### WP3. Protocol, complexity, and resource evidence

Use optimized builds and a documented monotonic timer, explicit warmup, at least five independently
reported batches per case, and enough iterations per batch to reduce timer-resolution effects.
Report batch medians and their spread; report p95 only with enough independent samples to support
it, otherwise mark it unavailable. Document the sampling rule and any outlier handling before
comparing changes. Record actual benchmark wall time from launch to completion, separate build and
profiling durations, and whether the five-minute goal was met.

For each stage, document the expected and observed complexity in terms of nodes, edges, payload bytes,
and concurrent runs. State assumptions and include the analyzed code paths; small empirical samples
suggest scaling behavior but do not prove asymptotic bounds. Compare normalized costs and growth
across sizes while holding other dimensions fixed; explain deviations and measurement noise.

Measure allocations and bytes in a separate instrumented Rust run using existing benchmark-only
counting or profiling tools where applicable. Record retained memory after completion and disposal;
state the measurement scope and allocator. Measure CPU time when the platform supplies a reliable
source and mark unavailable metrics explicitly. Profile hot paths only after a baseline indicates a
reason. Measure Rust, Wasm, JavaScript conversion, and runtime heap boundaries independently where
possible, and report unseparated costs as combined rather than attributing them speculatively.

Store results under the PERF-00 measurement convention: source SHA and dirty/tree identity,
workload revision and digest, environment and CPU, OS, target, Rust and Node versions, optimization
profile, feature set, allocator, warmup, iterations, batch counts, timings, and metric availability.
Keep raw machine-readable results and a human-readable record. Never present an unrun or stale
measurement as evidence.

### WP4. Optimization and regression workflow

Start from an unmodified measured baseline and select one hypothesis at a time: algorithmic work,
allocation/copy reduction, CPU behavior, or concurrency. Record expected benefit, complexity,
ownership, and compatibility implications before the change. Compare baseline and candidate on the
same machine with identical workloads, toolchains, features, and settings; alternate repeated runs
when practical. Explain noise and report both regressions and improvements across lanes. An effect
within measurement variability is inconclusive; do not claim a speedup. Keep an optimization only
when evidence supports its benefit and correctness and maintenance costs are acceptable.

Run the kernel-only tests and benchmark output assertions for each change. Before accepting an
optimization, run the applicable SDK-10 differential conformance with the Host, as well as API,
contract, generated, and full workspace checks when required by the touched surface. Changes to
shared code require validation of its other consumers. Short benchmark results do not replace these
checks. Evaluate hardware-independent allocation or scaling gates only after repeatable baseline and
noise studies, consistent with PERF-14; any baseline update requires recorded evidence. No absolute
wall-clock threshold is enforced on shared CI.

## Implementation and validation

1. After SDK-10's external Rust/Wasm prototype exists, implement the isolated build/test entry points
   and verify their actual dependency graphs, feature sets, freshness, and nonzero tests. Resolve the
   Wasm/SDK build conflict before passing the isolation gate.
2. Implement WP2 consumers and fixtures. Verify expected values and failure reporting, including a
   deliberately incorrect expected result and a stale artifact. Run the short suite twice on a named
   reference machine and report total elapsed time, variance, and any target miss.
3. Record the unoptimized baseline, complexity analysis, allocation and memory observations, and
   measurement limitations. Do not claim improvement from a baseline alone.
4. For each selected change, publish matched before/after measurements and applicable test counts;
   retain only supported optimizations. Execute SDK-10 conformance separately and report its result.
5. Document the independent commands and report format in the relevant benchmark guide. Use
   `./scripts/check.sh docs` after documentation changes, `git diff --check`, and the full and
   surface-specific checks required by AGENTS.md for the resulting implementation.

## Risks and mitigations

- **SDK-10 is not available.** Build and runtime measurements are blocked until its prototype exists;
  do not substitute Host measurements for kernel evidence.
- **A build silently pulls in the full SDK.** Inspect actual compilation and feature graphs for Rust
  and Wasm, not only the published manifest; fail the isolation gate when an excluded owner builds.
- **Short measurements are noisy.** Report independent batches and variability; use longer optional
  runs to investigate and mark uncertain comparisons inconclusive.
- **Parallel speedup hides higher CPU or memory cost.** Report latency, throughput, worker count,
  CPU when available, and retained memory together. Never change determinism or completion semantics
  for a benchmark gain.
- **An optimization changes another consumer.** Shared code remains owned in its current layer;
  validate both kernel and affected runtime consumers, including the differential corpus.

## Rollback

Remove or disable the measurement entry points before publication; retain historical records with
their source identity. Roll back an individual optimization independently if it violates behavior or
its measured benefit does not justify the cost. No public API change is proposed by this RFC.

## References

- [SDK-10](RFC-SDK-10-flektor-kernel.md), [PERF-00](RFC-PERF-00-measurement-baseline.md),
  [PERF-14](RFC-PERF-14-hardware-independent-regression-gates.md), and
  [PERF-07](RFC-PERF-07-distribution-footprint.md).
- [Benchmark guide](../../apps/benchmarks/README.md) and [scripts guide](../../scripts/README.md).
