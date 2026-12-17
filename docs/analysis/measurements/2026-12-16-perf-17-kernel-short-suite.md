# Measurement: PERF-17 kernel short suite (Rust lanes) baseline and the snapshot hypothesis

- Base commit: `57fa691f` plus the uncommitted example (`dirty: true` for the baseline binary); the
  candidate adds one planner line. Both binaries were built from the same tree apart from that line.
- Toolchain: rustc 1.100.1, `aarch64-apple-darwin`, release profile, system allocator.
- Machine: Apple M5 Pro, 18 logical cores, macOS, native run, no other load by design.
- Command: `cargo run --release -p flektor-core --features kernel --example kernel_benchmark`.
  The build graph is `flektor-core` with its `kernel` feature and shared dependencies only; it does
  not compile `flektor-runtime`, Host, the SDK, or connectors.
- Method: 5 independent batches per case after one warmup call, batch median reported with the
  minimum and maximum; each batch asserts its output outside the timed section. The three-run
  comparison uses the median of three process runs per binary, alternating base and candidate.
- Phase: baseline, then one before/after hypothesis.

## Baseline (two process runs)

The suite takes 4.8 s of wall time per run, well inside the five-minute target. The two runs agree
within 3% for every case except the 100 KiB expression (243.8 and 213.6 µs, a 12% spread).

| Lane | Nodes or payload | Median µs per run (run 1 / run 2) |
| --- | --- | ---: |
| compile, chain | 10 / 50 / 200 | 222 / 590 / 2,064 (run 1); 227 / 602 / 2,009 (run 2) |
| compile, branch and join | 10 / 50 / 200 | 247 / 750 / 2,713; 252 / 771 / 2,735 |
| run, pure chain | 10 / 50 / 200 | 38.8 / 457.5 / 5,818; 38.8 / 460.1 / 5,977 |
| run, pure branch and join | 10 / 50 / 200 | 39.0 / 459.0 / 5,819; 39.6 / 460.5 / 5,858 |
| run, application chain through the convenience runner | 10 / 50 / 200 | 45.4 / 460.8 / 5,409; 44.7 / 461.5 / 5,419 |
| mapping of a payload | 1 / 10 / 100 KiB | 6.3 / 26.4 / 243.8; 6.2 / 25.4 / 213.6 |
| concurrent runs of a 50-node chain, per run | 1 / 2 / 4 / 8 threads | 466 / 462 / 196 / 112; 467 / 464 / 195 / 128 |

Observed growth, for the analysis the RFC asks for:

- Compile grows close to linearly (exponent about 1.0 from 10 to 200 nodes for a chain, 1.2 for a
  branch and join).
- Run time per workflow grows with exponent about 1.8 from 10 to 200 nodes (38.8 → 5,818 µs, 150
  times for 20 times the nodes), and the shape of the graph (chain or fan-out and join) does not
  change it. It is a per-node cost that is itself linear in the node count.
- Payload mapping is linear in bytes (about 2.4 µs per KiB at 100 KiB).
- Two threads give no speed-up on the 50-node chain (462 µs per run against 466 µs), four give 2.4
  times and eight 4.2 times. The two-thread result was not explained and is recorded as observed.

A `sample` profile of the pure-run phase put `KernelRun::next` at 33% of on-CPU samples in that
capture (compile dominated the rest). Under `next`, `complete_node` (the transition and the planner
state rebuild) was 45% and `Planner::execution_snapshot` was 23%. That snapshot is built once per
node by `resolve_input_with_functions` and clones every node's output and status.

## Hypothesis: resolve each node input with the node-scoped snapshot

The Host paths already resolve inputs with `Planner::execution_snapshot_for(spec)`, which hydrates
only the outputs a node references. The kernel's `resolve_input_with_functions` was the only caller
using the full snapshot. The candidate changes that one call in
`engine/core/src/application/plan/planner.rs`. Expected benefit: removes the per-node clone of all
prior outputs; complexity unchanged; no public signature change; Host consumers do not call it.

Median of three process runs per binary, alternating:

| Case | Base µs | Candidate µs | Ratio |
| --- | ---: | ---: | ---: |
| pure chain, 10 nodes | 38.6 | 35.4 | 0.92 |
| pure chain, 50 nodes | 459.0 | 366.9 | 0.80 |
| pure chain, 200 nodes | 5,838.8 | 4,233.1 | 0.73 |
| branch and join, 200 nodes | 5,847.7 | 4,234.9 | 0.72 |
| application chain, 200 nodes | 5,404.6 | 4,088.1 | 0.76 |
| payload mapping, 1 / 10 / 100 KiB | 6.0 / 25.5 / 216.9 | 6.1 / 25.4 / 219.0 | 1.01 / 1.00 / 1.01 |
| concurrent 50-node chain, 1 / 2 / 4 / 8 threads | 460.8 / 466.3 / 196.8 / 123.9 | 360.9 / 355.7 / 170.2 / 96.5 | 0.78 / 0.76 / 0.86 / 0.78 |

The effect is 20–28% on workflows of 50 nodes and more, 8% at 10 nodes, and neutral for single-node
payload mapping. It is above the 3% spread between process runs, and the three runs of each binary
agree within 2% at 200 nodes. No lane regressed. The run is still super-linear (exponent about 1.7
after the change); the remaining terms are the full status map in the snapshot and the planner
state rebuild in `TransitionKernel::apply`, which are shared with the Host path and are PERF-13
territory, not changed here.

Verification of the candidate: `kernel_v1` (73-case shared corpus and the kernel-only cases) 4
tests passed; `./scripts/check.sh affected flektor-core` passed.

Limits:

- Rust lanes only. The TypeScript and Wasm boundary lane, allocation and retained-memory
  measurements, and CPU time are not run (`unavailable` in the report), and the SDK-10 differential
  conformance with the packaged Wasm could not run here because `wasm-opt` is not installed.
- The wrong-expected-result check is a unit test in the example, and `check.sh kernel-suite`
  rejects an incomplete or stale report and rebuilds the example on every run. Both were added after
  this measurement and do not change its numbers.
- The suite is one example of `flektor-core`. `cargo tree` for the `kernel` feature (native) and
  `kernel-bindings` (`wasm32-unknown-unknown`) lists only `flektor-core`, `flektor-contracts` and
  `flektor-plugin-sdk` as first-party packages; the gate enforces it.
- Five batches per case, so p95 is marked unavailable.
- The profile was captured while the compile lane still ran, so its shares are indicative only.

## Addendum: allocations per kernel run (same day)

`kernel_allocation_benchmark` (feature `kernel-alloc`, benchmark-only counting allocator, system
allocator underneath, 20 sequential runs per case after one warmup, compile outside the counted
window) counts blocks and bytes per `KernelRun`. The counts are deterministic: the base and candidate
binaries were each run once and the figures are whole-run averages over 20 identical runs.

| Case | Blocks per run, base → candidate | Bytes per run, base → candidate | Peak live bytes |
| --- | ---: | ---: | ---: |
| chain, 10 nodes | 1,664 → 1,467 (−12%) | 265,360 → 230,380 (−13%) | 592 KB (unchanged) |
| chain, 50 nodes | 20,344 → 15,251 (−25%) | 3,095,758 → 2,119,114 (−32%) | 1.23 MB (unchanged) |
| chain, 200 nodes | 262,012 → 181,239 (−31%) | 39,317,792 → 23,332,284 (−41%) | 3.78 MB (unchanged) |
| branch and join, 200 nodes | 262,394 → 181,820 (−31%) | 39,414,450 → 23,450,036 (−41%) | 5.59 MB (unchanged) |

This supports the timing result by an independent measure: the node-scoped snapshot removes 31% of
the allocations and 41% of the bytes at 200 nodes, and the retained memory is unchanged because the
snapshot is dropped after each node. Allocation still grows super-linearly after the change (blocks
per run grow 12.4 times from 50 to 200 nodes, exponent 1.8), which points at the same planner state
rebuild and full status map described above. Per node at 200 nodes the candidate still allocates 907
blocks and 117 KB, against 1,310 and 197 KB before.

Retained memory after disposal and CPU time are still not measured; the peak live figure above is
the process-wide peak during the counted window, which includes the benchmark's own data.

## Wasm lane (Node, candidate sources)

The Wasm kernel was built with the product recipe of `sdk/typescript/scripts/generate-wasm-kernel.ts`
(`flektor-core` with `decimal,kernel-bindings`, `wasm32-unknown-unknown`, profile `release-size`,
wasm-bindgen 0.2.130 with `--target nodejs`) but **without the `wasm-opt` pass**, which is not installed
here (`check.sh generated` needs Binaryen 133). The module is therefore the unoptimized 7.9 MB output and
the absolute figures are an upper bound for the shipped artifact. The workload is the same pure chain of
`mapping` nodes as the Rust suite, driven through `WasmKernelDefinition.start` and `next_step` in Node 24,
with JSON in and out. Median of 5 batches of 20 runs on the Apple M5 Pro:

| Nodes | Wasm run (µs) | Native run (µs) | Wasm / native |
| ---: | ---: | ---: | ---: |
| 10 | 186 | 38.8 | 4.8 |
| 50 | 1,006 | 459.0 | 2.2 |
| 200 | 9,117 | 5,839 | 1.6 |

Wasm compile of the same chains takes 1.1 / 1.9 / 5.0 ms for 10 / 50 / 200 nodes. The outputs match the
native ones (`ordinal` and `value` of the last node). The ratio falls with size, so the fixed boundary cost
(JSON parse and string copies per call) dominates small workflows, and the engine work scales like native.
This is a measurement, not a gate: the RFC sets no Wasm threshold, and the optimized artifact and the
TypeScript SDK conformance run (SDK-10) still need `wasm-opt`.

### Shipped artifact (with `wasm-opt` 133)

Binaryen 133 was then installed with `scripts/toolchain/install_binaryen.sh` (checksum verified) and the
kernel module regenerated with `generate:wasm-kernel`; the packaged module is 4.5 MB (7.9 MB unoptimized).
The same workload on the packaged module gives 213 / 971 / 8,773 µs for 10 / 50 / 200 nodes (compile 1.0 /
2.3 / 4.9 ms), within noise of the unoptimized figures above: The lane is `apps/benchmarks/scripts/kernel_wasm_benchmark.mjs`; `wasm-opt -Oz` shrinks the artifact and does
not change the run time, so the Wasm / native ratios above (4.8 / 2.1 / 1.5) stand for the shipped
artifact. The packaged kernel passes `check:wasm` (73 shared conformance cases, 2 schema and profile gates,
one external-handler run) and the 9 kernel package tests.
