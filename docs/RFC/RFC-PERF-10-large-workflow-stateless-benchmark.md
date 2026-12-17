# RFC PERF-10: Large-workflow stateless benchmark

**Status:** Completed 2026-12-03 as an evidence-only characterization; the adoption target was not
met. WPs 1–10, B39–B41, the seeded latency fixture, Linux cgroup-v2 Rust and TypeScript runners,
and the clean PERF-08 current-baseline session are implemented. Clean aarch64
Linux/cgroup-v2 Rust B39 cells at 1, 2, and 4 vCPU, compact B40 cells at all three limits, and B41 `in_process` and
`process` cells at each of 1, 2, and 4 vCPU are recorded in
[`2026-11-29-perf-10-linux-smokes.md`](../analysis/measurements/2026-11-29-perf-10-linux-smokes.md);
the TypeScript results are also recorded in
[`2026-11-30-perf-10-typescript-b41.md`](../analysis/measurements/2026-11-30-perf-10-typescript-b41.md).
The minimum defined B39 workload (40 nodes, 10 KiB, 25/s) was also measured at all three CPU limits
and remains overloaded, with 3.65–8.35 successful executions/s and p99 overhead of 14.9–35.2 seconds.
Two additional 120-node, 100-KiB B39 cells at 4 vCPU, targeting 25/s and 100/s, had only 314 and
248 successes from 12,392 and 47,779 admitted calls. `HOST_MEMORY_PRESSURE` accounted for 12,051
and 47,488 failures, and p99 overhead was 36.2 and 28.1 seconds, respectively.
Reducing the 25/s cell's client pool from 100 to 25 lowered process RSS but did not prevent
`HOST_MEMORY_PRESSURE`: three runs had a median of 12,548 such failures, 292 successes, and 8.47-second
p99 overhead (8.37–8.53 s). The repeated cell is recorded in
[`2026-11-30-perf-10-b39-120n-100k-25s-repeats.md`](../analysis/measurements/2026-11-30-perf-10-b39-120n-100k-25s-repeats.md).
At 10 KiB responses with the same 120 nodes, 25/s, 25 clients, and 4 vCPU, 1,575 of 1,603 admitted
calls succeeded without memory-pressure errors, but 10,942 offers were rejected and p99 overhead
was 13.5 seconds.
Three repeated 120-node, 50-KiB runs under the same conditions had median throughput of 2.558/s,
10,752 rejected offers, no memory-pressure errors, and 11.70-second p99 overhead (10.98–13.04 s).
The repeated cell is recorded in
[`2026-11-30-perf-10-b39-120n-50k-25s-repeats.md`](../analysis/measurements/2026-11-30-perf-10-b39-120n-50k-25s-repeats.md).
Increasing its pool to 100 admitted only 1,247 calls, with 1,028 successes, 12,029 rejections, and
97.95-second p99 overhead; 129 failures reported `HOST_MEMORY_PRESSURE`.
For 10-KiB responses, the 100-client pool likewise had fewer admissions and successes than the
25-client pool and raised p99 from 13.5 to 79.6 seconds, without memory-pressure errors.
At 50/s on the 10-KiB workload with 50 clients, actual offers fell to 39.46/s; only 1,202 calls
succeeded, 22,457 offers were rejected, and p99 overhead was 35.1 seconds.
Three 120-node, 10-KiB runs at a 100/s target with 100 clients reached a median actual rate of
64.46/s and 1.723 successes/s; median p99 overhead was 83.91 seconds. The repeated cell is in
[`2026-11-30-perf-10-b39-120n-10k-100s-repeats.md`](../analysis/measurements/2026-11-30-perf-10-b39-120n-10k-100s-repeats.md).
The aarch64 B39 node-count sweep at 10 KiB, 25/s, 25 clients, and 4 vCPU remained overloaded at all
four sizes. Every point is the median of three runs:

| Nodes | Actual offers/s | Successes/s | Rejected | Errors | Engine overhead p99 |
| ---: | ---: | ---: | ---: | --- | ---: |
| 40 | 24.49 | 10.955 | 7,596 | `ADAPTER_FAILED` 485–516 | 2,289.4 ms (2,256.1–2,337.5) |
| 80 | 22.38 | 4.516 | 10,631 | `ADAPTER_FAILED` 75–81; `INTERNAL` 1 | 6,204.4 ms (6,025.0–6,384.9) |
| 120 | 20.90 | 2.590 | 10,929 | `ADAPTER_FAILED` 21–36; `INTERNAL` 3 | 12,468.2 ms (12,164.4–13,496.9) |
| 160 | 19.96 | 1.659 | 10,977 | `ADAPTER_FAILED` 19–27 | 22,120.9 ms (18,163.7–22,719.4) |

Every point rejects most offered work. The repeated 40-node cell rejected 7,564–7,629 offers and
achieved 10.865–11.101 successes/s. The repeated 80-node cell rejected 10,601–10,636 offers and
achieved 4.501–4.550 successes/s. The repeated 120-node cell rejected 10,928–11,029 offers and
achieved 2.584–2.620 successes/s. The repeated 160-node cell rejected 10,804–11,058 offers and
achieved 1.623–1.667 successes/s. Throughput falls and p99 latency rises with node count; none
demonstrates the adoption target. The repeated records are the [40-node session](../analysis/measurements/2026-11-30-perf-10-b39-40n-10k-25s-repeats.md),
[80-node session](../analysis/measurements/2026-11-30-perf-10-b39-80n-10k-25s-repeats.md),
[120-node session](../analysis/measurements/2026-11-30-perf-10-b39-120n-10k-25s-repeats.md), and
[160-node session](../analysis/measurements/2026-11-30-perf-10-b39-160n-10k-25s-repeats.md).
Every cell in the initial aarch64 characterization is overloaded. Its six historical B41 cells
miss the engine overhead target, with p99 between 106.6 and 181.3 seconds across successful and
failed samples. The 2026-12-02 WP10 reference adds 50-node compact B39 and a 50-node full-graph B41
service-profile cell. Three Rust runs per allocator/rate confirm that both allocators pass at 10/s
and exceed the p99 budget at 25/s, so their 50/s steps are skipped; the derived estimate is 9 Hosts
for 83/s, not a capacity claim. B41 at 10/s completes all 6,000 requests with p99 overhead 49.0 ms,
while cgroup memory rises from 712 MiB to 1,496 MiB through the 10-minute window and does not
plateau. See
[`2026-12-02-perf-10-wp10-reference-cell.md`](../analysis/measurements/2026-12-02-perf-10-wp10-reference-cell.md).
No recorded cell demonstrates the adoption target of more than 100 nodes and more than 50
successful evaluations per second while keeping p99 engine overhead below 200 ms. The 50-node
compact Rust reference passes the p99 budget at 10/s but exceeds it at 25/s for both allocators;
the B41 service-profile cell passes throughput and p99 at 10/s, but its RSS does not plateau in the
10-minute window. The full manual matrix and native x86_64 performance characterization were not
run, and the emulated x86_64 architecture smoke is not performance evidence. This RFC makes no
capacity claim and is closed with these evidence limits; the missed target is not treated as a pass.
The external response validation adjustment is covered by the 100-seed full/compact equivalence
test: decoded HTTP scores are checked by the harness, while the workflow validator claims only the
decision-input score.

A derived reading of the repeated node-count sweep (2026-11-30) shows that CPU per execution grows
almost quadratically. The cgroup snapshots bracket the steady-state window, so dividing a run's
cgroup CPU seconds by its steady-state admitted executions approximates CPU per execution, and
dividing them by the elapsed 100-ms CFS periods gives the cores used:

| Nodes | cgroup CPU s | Admitted | CPU per execution (approx.) | Cores used of 4 | Throttled periods |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 1,182.8 | 7,100 | 0.167 s | 1.97 | 0 |
| 80 | 1,463.3 | 2,828 | 0.517 s | 2.42 | 1 |
| 120 | 1,779.4 | 1,622 | 1.097 s | 2.91 | 0 |
| 160 | 1,881.5 | 997 | 1.887 s | 3.13 | 6 |

The CPU-per-execution slope between 40 and 160 nodes is `k = 1.75`. At the adoption target of 50 evaluations/s on 4 vCPU at 70% utilization, the CPU budget
is about 56 ms per execution, roughly 20 times below the 120-node figure. A source review attributes
the slope to per-activation work proportional to workflow size
([PERF-12](RFC-PERF-12-large-workflow-commit-costs.md),
[PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md)).

The WP8 sweeps ran on 2026-11-30 as single runs per point, at the owner's request, and are recorded
in [`2026-11-30-perf-10-wp8-host-tuning-sweeps.md`](../analysis/measurements/2026-11-30-perf-10-wp8-host-tuning-sweeps.md).
At 120 nodes and 10 KiB, worker concurrency 32, 64, and 128 lowered success throughput from 2.480/s
at the default of 16 to 2.411/s, 2.107/s, and 0.900/s while the container used 3.0–3.2 of 4 cores;
at 128, 578 executions failed with `DEPENDENCY_SATURATED`. Worker slots held during I/O are not a
primary bound. At 120 nodes and 100 KiB, a 1-GiB or 2-GiB retained-payload budget removed all
`HOST_MEMORY_PRESSURE` failures (12,570 at the 256-MiB default) and reached 2.446/s and 2.301/s with
peak RSS near 2.1 GiB of 8 GiB.

**Priority:** **P0** for the credit decision adoption series. Every other performance decision in
the series depends on its results.

**Owners:** `apps/benchmarks` (Rust and TypeScript lanes), `hosting/testkit` (local fault server),
[`docs/analysis/measurements`](../analysis/measurements/README.md) (session records). The benchmark
owner reviews it.

**Source analysis:** [Credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
(AD-01), [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md).

**Code baseline:** `d06dd1a0` (2026-11-29). Recheck lane names, environment variables, and fixture
digests before implementation.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) session format. The TypeScript lanes
that need in-process connectors use [SDK-05](RFC-SDK-05-service-runtime-profile.md) when it lands;
before that they record the sidecar path.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [PERF-00](RFC-PERF-00-measurement-baseline.md), and the
[measurement guide](../analysis/measurements/README.md). This RFC adds measurements only. It changes
no product behavior, adds no CI latency gate, and makes no capacity claim in a feature guide.

## Summary

The adoption review asks whether a stateless Host can run policies of more than 100 nodes, with
10–100 KB outputs, at more than 50 evaluations per second, adding less than 200 ms at p99 beyond the
time spent in external calls. The clean Linux/cgroup-v2 lanes now separate engine overhead and
external latency for Rust and TypeScript, but the initial high-load cells were overloaded. The
50-node WP10 compact Rust cells pass the 200-ms p99 budget at 10/s for both allocators and exceed it
at 25/s. The 50-node full-graph B41 service-profile cell passes throughput and p99 at 10/s, but its
RSS continues rising through the 10-minute window. The estimated Rust Host count for 83 evaluations
per second is 9 at the observed 10/s rate; this is not a capacity claim. No recorded cell
demonstrates the adoption target at more than 100 nodes and more than 50 successful evaluations/s.

The RFC adds Rust B39/B40 and TypeScript B41, bounded rate-paced admission, Linux cgroup-v2 image
runners, and the post-PERF-09 six-case PERF-08 rerun. Its clean Linux characterization covers the
reduced 120-node, 50-KiB, 50/s B39 workload at all three CPU/memory limits, the minimum defined
40-node, 10-KiB, 25/s B39 workload at all three limits, compact B40 at all three limits, and B41
`in_process` and `process` at 1, 2, and 4 vCPU/2, 4, and 8 GiB. The Rust generator/equivalence
suite passes 20 tests, including 100 seeded full/compact output comparisons. Three-run WP10 Rust
cells confirm the 10/s p99 gate and 25/s overload for both allocators. The full manual matrix and
native x86_64 performance characterization were not run and are outside this evidence-only closure.
The HTTP response check follows the
documented harness adjustment; the validator does not claim to validate connector output. The
minimum B39 results are recorded in
[`2026-11-30-perf-10-b39-minimum-cell.md`](../analysis/measurements/2026-11-30-perf-10-b39-minimum-cell.md);
the 100-KiB, 100/s cell is in
[`2026-11-30-perf-10-b39-100k-100s.md`](../analysis/measurements/2026-11-30-perf-10-b39-100k-100s.md).
The 25/s cell is recorded in
[`2026-11-30-perf-10-b39-100k-25s.md`](../analysis/measurements/2026-11-30-perf-10-b39-100k-25s.md).
The bounded 25-client comparison is in
[`2026-11-30-perf-10-b39-100k-25s-25clients.md`](../analysis/measurements/2026-11-30-perf-10-b39-100k-25s-25clients.md).
The corresponding 10-KiB response cell is recorded in
[`2026-11-30-perf-10-b39-10k-25s-25clients.md`](../analysis/measurements/2026-11-30-perf-10-b39-10k-25s-25clients.md).
The 50-KiB response cell is in
[`2026-11-30-perf-10-b39-50k-25s-25clients.md`](../analysis/measurements/2026-11-30-perf-10-b39-50k-25s-25clients.md).
The 100-client comparison is recorded in
[`2026-11-30-perf-10-b39-50k-25s-100clients.md`](../analysis/measurements/2026-11-30-perf-10-b39-50k-25s-100clients.md).
The 10-KiB comparison is in
[`2026-11-30-perf-10-b39-10k-25s-100clients.md`](../analysis/measurements/2026-11-30-perf-10-b39-10k-25s-100clients.md).
The 50/s measurement is recorded in
[`2026-11-30-perf-10-b39-10k-50s.md`](../analysis/measurements/2026-11-30-perf-10-b39-10k-50s.md).
The 40-node cell is in
[`2026-11-30-perf-10-b39-40n-10k-25s.md`](../analysis/measurements/2026-11-30-perf-10-b39-40n-10k-25s.md).
The 80-node cell is in
[`2026-11-30-perf-10-b39-80n-10k-25s.md`](../analysis/measurements/2026-11-30-perf-10-b39-80n-10k-25s.md).
The 160-node cell is in
[`2026-11-30-perf-10-b39-160n-10k-25s.md`](../analysis/measurements/2026-11-30-perf-10-b39-160n-10k-25s.md).

## Evidence

- `host_public_benchmark` (`apps/benchmarks/benches/host_public_benchmark.rs`) builds a chain of
  `core.mapping` nodes ending in `core.end`. It accepts only 10, 20, or 40 nodes and 1,024 or 65,536
  output bytes, with up to 512 clients and an open-loop target rate.
- The [PERF-08 session](../analysis/measurements/2026-11-23-perf-08-stateless-macos.md) recorded, at
  500 offered requests per second on an 18-core macOS host, p50 of 194 ms (10 nodes), 750 ms
  (20 nodes), and 3.5 s (40 nodes) with 1 KiB outputs, unsuccessful requests in every case, and
  54.9 MB allocated for one 20-node execution. The session states that the rows describe overload,
  not sustainable capacity.
- The [PERF-09 after session](../analysis/measurements/2026-11-24-perf-09-payload-ownership-after.md)
  measured view and journal clones after node outputs became shared immutable payloads; no end-to-end
  stateless load lane has been rerun since.
- The stateless review's single-caller chain recorded 348.5 ms at 128 nodes before PERF-08; that
  path has since changed.
- `apps/benchmarks/typescript/host-operator-call.ts` (B30) measures one sequential call per lane;
  there is no concurrent TypeScript lane.
- `hosting/testkit` provides the loopback fault server used by the HTTP provider promotion tests
  (`connectors/http/provider/tests/promotion.rs`).

## Goals and non-goals

Goals:

- Report engine overhead (end-to-end latency minus critical-path external time) at p50, p95, and
  p99 for decision-shaped workflows of 40, 80, 120, and 160 nodes.
- Cover 10, 50, and 100 KB external responses and 25, 50, 100, and 200 evaluations per second.
- Run under Linux container limits of 1 vCPU / 2 GiB, 2 vCPU / 4 GiB, and 4 vCPU / 8 GiB.
- Compare the Rust SDK in-process Host with the TypeScript SDK in `in_process` and `process`
  isolation.
- Quantify the effect of a compact graph (the same logic in fewer nodes, see
  [AUTH-05](RFC-AUTH-05-graph-compaction-diagnostics.md)).
- Rerun the PERF-08 matrix after PERF-09 so the series starts from current numbers.

Non-goals:

- A CI latency gate or a published capacity claim.
- Changes to runtime code. Fixes belong to [PERF-11](RFC-PERF-11-host-operator-cost-under-load.md)
  and [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md).
- Durable (PostgreSQL) Hosts.

## Decided design

### WP1. Decision-shaped workload generator

Add a deterministic generator to `apps/benchmarks` that emits a Graph document from
`(nodes, responseBytes, seed)`, with a fixed workload revision and a recorded digest:

| Share | Node kind | Role |
| ---: | --- | --- |
| 15% | `FLEKTOR.HTTP:REQUEST` | External call to the fault server |
| 55% | `core.mapping` | Projections and transforms reading upstream outputs with `@node` references and `$` operators |
| 10% | `MATCH` or edge `when` predicates | Routing on upstream values |
| 10% | `FLEKTOR.DATA:VALIDATE` | Validation of the decision input score |
| 5% | `FLEKTOR.ASSET:DECISION_TABLE` | Rule lookup on a pinned asset of 200 rules |
| 5% | `$decimal` formulas inside mapping | Exact arithmetic |

The graph has layers of width 1 to 8 so independent HTTP calls run in parallel, and one `END` node
of class `http`. A compact variant expresses the same results with mapping and routing folded into
the input of the consuming node and into edge predicates; it records its own node count. Both
variants are checked for equal terminal output on 100 seeded inputs.

The current connector graph rules do not allow an HTTP connector to feed `FLEKTOR.DATA:VALIDATE` by
a trigger edge. Directly referencing the HTTP output from that validator produced `NODE_FAILED` in
the Host test, while the same response-body reference works in `core.end`. The lane therefore
validates the decision event score through `FLEKTOR.DATA:VALIDATE` and separately checks each
decoded HTTP response score in the benchmark harness. This is a documented workload adjustment;
the validator does not claim to validate the connector's response.

### WP2. Fault server latency model

Extend the testkit fault server with a seeded latency distribution per route (default p50 80 ms,
p95 200 ms, p99 300 ms) and response bodies of the configured size. Each response carries the
server-side delay it applied in a header so the harness can compute external time per call.

### WP3. Engine overhead metric

For each execution, the harness reads the terminal trace (node timings and traversed edges),
computes the critical path through HTTP nodes using the server-reported delays, and records
`overhead = endToEnd - criticalPathExternal`. It also records end-to-end latency, success count,
error codes, process CPU, peak RSS, and, in a separate DHAT run, allocations per execution.

### WP4. Rust lanes

Add lanes B39 (`decision_load`) and B40 (`decision_load_compact`) to `host_public_benchmark` or a
sibling binary, using a Rust Host with the `http`, `data-validation`, `decision-table`, and
`decimal` features. Load is rate-paced with a bounded in-flight client pool. Each tick offers one
request; when all clients are occupied, the runner records that offer as rejected and does not
queue it. End-to-end latency starts at the offer, and the report separates offered, admitted,
rejected, completed, and drained work. A 60-second warmup is followed by 10 minutes of steady state
per cell. The full matrix
is nodes {40, 80, 120, 160} × response {10, 50, 100} KB × rate {25, 50, 100, 200} × container
{1, 2, 4} vCPU; a reduced smoke matrix (120 nodes, 50 KB, 50/s, 2 vCPU) is the default.

### WP5. TypeScript lanes

Add lane B41 (`ts_decision_load`) under `apps/benchmarks/typescript` with the same workload digest,
bounded admission, and response checks; run it through `Flektor.create` in `in_process` and `process`
isolation. Until SDK-05 lands, record the Host Operator PortBridge path and mark the cell as such;
after SDK-05, record the `service` profile. The TypeScript lane uses an exact BigInt minor-unit
Host Operator for decimal addition because the current embedded runtime does not expose `$decimal`.

### WP6. Container runner

Run lanes inside a Linux container with cgroup v2 CPU and memory limits, on x86_64 and aarch64.
The session records the image digest, kernel, cgroup limits, and the observed CPU throttling counters
so throttling is visible in the results.

### WP7. Current baseline

Rerun the PERF-08 six-case matrix on its original host and toolchain at the clean current baseline
and record it beside the PERF-08 final snapshot. The 2026-11-29 run is recorded in
[`2026-11-29-perf-10-current-baselines.md`](../analysis/measurements/2026-11-29-perf-10-current-baselines.md).

### WP8. Diagnostic configuration sweeps

Two Host settings bound the B39 results independently of per-activation cost, and both can be
varied without runtime code changes. Run each sweep on the repeated 120-node cell (10 KiB, 25/s,
25 clients, 4 vCPU / 8 GiB) unless stated otherwise, three runs per point:

- **Worker admission.** `worker.concurrency` resolves to `clamp(available_parallelism × 4, 4, 256)`
  for managed Hosts, which is 16 at 4 vCPU. The worker holds its admission permit for the whole
  delivery, including the await on an HTTP provider call
  ([`engine/runtime/src/worker/loop.rs`](../../engine/runtime/src/worker/loop.rs)). Sweep
  `FLEKTOR_BENCH_WORKER_CONCURRENCY` at 16, 32, 64, and 128. If success throughput rises and mean cores
  used approach the limit, worker slots held during I/O are a primary bound and
  [PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md) WP2 proceeds.
- **Retained payload budget.** Managed Hosts default `limits.retainedPayloadBytes` to 256 MiB of
  compact JSON bytes regardless of the container memory limit
  ([`engine/runtime/src/config.rs`](../../engine/runtime/src/config.rs)). The 100-KiB cells failed
  with `HOST_MEMORY_PRESSURE` while process RSS stayed near 1.1 GiB of an 8-GiB limit. Repeat the
  120-node, 100-KiB, 25/s, 25-client cell at 256 MiB, 1 GiB, and 2 GiB, recording RSS and the
  cgroup memory peak, to separate the default's sizing from real memory exhaustion.

The runner forwards only listed variables into the container, so this WP adds
`FLEKTOR_BENCH_WORKER_CONCURRENCY` and `FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES` to
`apps/benchmarks/scripts/run-perf10-container.sh` and to the B39 harness. The JSON report records
the configured values under `host.configured` and the worker concurrency and retained-payload limit
reported by Host status under `host.effective`. Each sweep is a separate
measurement session; it is a diagnostic, not a recommended production setting.

### WP9. Measurement validity for release comparisons

Added 2026-11-30 from the [release performance analysis](../analysis/release-performance-bottlenecks.md).
Several harness properties can change the apparent result independently of Host cost. Each item is
a harness or report change; none changes runtime code.

- **Fixture CPU.** The Rust harness runs the fault server in the benchmark process, so the cgroup
  CPU delta includes the load generator, the Host, and the fixture. The 120-node, 10-KiB, 25/s cell
  at `9a658eb2` used 311 ms of CPU per success, which projects to about 15.5 cores at 50/s. Report
  fixture CPU separately, either by running the fault server in its own process or cgroup or by
  recording its thread CPU time, before that projection is used to size the Host.
- **Successful-only percentiles.** Both emitters compute percentiles over every completed sample,
  including failures. Report successful-only end-to-end and overhead percentiles beside the current
  ones in the Rust and TypeScript lanes, and convert nanoseconds once in the emitter. The B41
  2-vCPU `in_process` p99 of 178,049.7 ms was misread as 178 ms in prose; the six B41 cells range
  from 106.6 to 181.3 seconds.
- **Equal acceptance predicates.** `external_critical_path` in the Rust harness returns 0 when the
  trace is missing and stops silently when no remaining node has all predecessors resolved, so the
  overhead of such a sample equals its end-to-end time. The TypeScript lane requires complete
  external delays and a usable critical path. Count missing traces, missing delays, and incomplete
  paths in both lanes and apply the same success predicate before comparing them.
- **Client post-processing.** The Rust sample ends at `host.run`, then the client walks the trace
  with a linear search and `Vec::remove` per node, which is quadratic in executed nodes. This runs
  inside the client permit and the cgroup window but outside the recorded latency. Time it, and if it
  is material replace it with one indegree traversal checked against the current algorithm on
  complete and incomplete traces.
- **Offered rate.** The pacer uses `MissedTickBehavior::Skip`, so a saturated generator offers less
  than the target without an explicit rejection. Every report already records the actual offered
  rate; a release comparison states it beside the target and treats a shortfall above 1% as a
  generator limit, not Host capacity.

The report adds these fields without removing existing ones, so earlier sessions remain readable.

WP9 report instrumentation is implemented. The Rust and TypeScript reports now include successful-only
percentiles, measurement gaps, client post-processing time, and the generator rate-limit flag.
Both emitters select percentile indices by rounding up; the Rust percentile calculation was aligned
after the smoke runs below, so those runs do not validate the revised calculation.
An additional five-second B39 smoke on clean candidate `566ed6a5e2a84f7444723fbdf067dd2d7c687c49`,
based on `ab1abf826d582d8bf9bb33c7fb9d9265a4b06954` with the pending PERF-10 changes, ran the
revised calculation on aarch64 Linux at 40 nodes, 10 KiB, 25 offers/s, and 2 vCPU. It completed
68 executions successfully, rejected 54 offers, and reported no measurement gaps. The generator
fell below its target rate; this short smoke is not capacity evidence. Raw report SHA-256:
`06c4ec398f0bbc29e8eb9a2037718e82c2ffc1460831075e06ef5e1ebeff7f46`.
Rust B39 and B40 measure the fixture in a separate process. An isolated clean aarch64 Linux smoke
at candidate `2c7330825f666f9140cb9c5d85e1eb2ea36dcb26` ran B39 with 40 nodes, 10 KiB responses,
25 offers/s, 25 clients, and 2 vCPU / 4 GiB. The five-second steady-state window completed 51
executions successfully with no measurement gaps. The fixture used 40 CPU ms and client
post-processing p99 was 0.165 ms. The report flagged the generator rate shortfall. Use this smoke to verify report collection. Raw report SHA-256:
`457e424e90fa5fec04e8c4b45035e03863ebd58de2ca8443e71c51743ec8eff1`.

The matching five-second B41 smoke on the existing PortBridge adapter path completed all 120
admitted requests successfully out of 125 offers and reported zero measurement gaps. Its
successful-only overhead p99 was 1.056 s. This is a smoke for the same reporting fields, with no
claim about the service profile. Raw report SHA-256:
`b821ac290c8aa293db4367d930e55066911629d02342962f16677311b70e41c6`.

The compact B40 smoke completed all 67 admitted requests successfully. B41 with process isolation
completed all 103 admitted requests successfully. Both used the same candidate at 40 nodes,
10 KiB, 25 offers/s, 25 clients, and 2 vCPU, with zero measurement gaps. Raw report SHA-256 values
for B40 and B41 process isolation:
`497340b682d69cacc386d1d441625114c9511a0272b56b1249f6fd5e6f48e921` and
`bb8b5590094cf33e27744111e81595ccadb05b54a598f64619c4b1f38c97c45e`.

Two further 20-second B39 diagnostics on the same candidate at 4 vCPU / 8 GiB measured
client post-processing p99 of 1.39 ms at 120 nodes and 0.90 ms at 160 nodes. The corresponding
successful engine overhead p99 values were 12.84 s and 15.15 s. Both runs were limited by the
generator. This evidence does not justify changing the trace traversal for these workloads.
Raw report SHA-256 values for 120 and 160 nodes:
`44862ad336f57a9ef851a336acd8262056e5d34b4658cf3a08fb7c414efa36d3` and
`52dbeca9ab0d4ef794e81337f99b4b2612cbb47947ea98d4f6735e65481a1070`.

### WP10. Compacted-policy reference cell (amendment 2026-12-01)

The 2026-12-01 adoption follow-up refines the workload. Production traffic of about 10,000
evaluations per minute (about 167 per second) is already spread over many pods with horizontal
scaling, split evenly between synchronous and asynchronous callers (about 83 per second each); the
asynchronous side can be throttled at its queue. Policies are expected to have about 50 nodes after
compaction ([AUTH-05](RFC-AUTH-05-graph-compaction-diagnostics.md)). Throughput per Host is
therefore not the question; cost per evaluation and latency per pod are.

The reference cell is implemented and recorded in
[`2026-12-02-perf-10-wp10-reference-cell.md`](../analysis/measurements/2026-12-02-perf-10-wp10-reference-cell.md):
the Rust allocator ladders pass at 10/s and stop after p99 exceeds the budget at 25/s, while the
B41 full-graph counterpart passes at 10/s with the SDK `service` profile. The B41 RSS series rises
throughout the 10-minute window; this result does not establish a memory plateau.

The requested measurements are:

- B39 compact variant at 50 nodes, 10 KiB responses, 4 vCPU / 8 GiB, with offers stepped at 10, 25,
  and 50 per second per Host until the p99 engine overhead exceeds 200 ms.
- Report CPU-seconds per successful evaluation, peak and steady RSS, p50/p95/p99 engine overhead,
  and the highest offered rate per Host that meets the 200-ms p99 overhead budget.
- Derive the Host count for 83 evaluations per second as `ceil(83 / sustainable rate per Host)`
  and state it as an estimate, not a capacity claim.
- Run the cell with the system allocator and with jemalloc
  ([SDK-05](RFC-SDK-05-service-runtime-profile.md) WP7), and on B41 `in_process` once the `service`
  profile exists.

The cell changes no runtime code. Its record goes under `docs/analysis/measurements/` with the
standard metadata.

### WP10 implementation guide

1. **Node count.** `apps/benchmarks/benches/decision_workflow_benchmark.rs` accepts only 40, 80,
   120, and 160 nodes (`if ![40, 80, 120, 160].contains(&parameters.nodes)`). Add 50.
   - Check that `node_counts` distributes 49 logic nodes over the kind weights without an empty
     kind that the generator requires.
   - The `workloadDigest` for existing counts must not change. Add a test for this.
2. **TypeScript parity.** Accept 50 in `apps/benchmarks/typescript/decision-load.ts`. Confirm that
   the Rust and TypeScript generators produce the same `workloadDigest` at 50.
3. **Driver.** Add a script under `apps/benchmarks/` or `scripts/` that steps
   `FLEKTOR_BENCH_RATE` through 10, 25, and 50 with `FLEKTOR_BENCH_LANE=decision_load_compact`,
   `FLEKTOR_BENCH_NODES=50`, `FLEKTOR_BENCH_RESPONSE_BYTES=10240`, and `FLEKTOR_BENCH_VCPUS=4`,
   inside the WP6 container runner with an 8 GiB limit. It stops at the first step whose p99
   engine overhead exceeds 200 ms.
4. **Allocator.** Run the script twice, with and without `--features alloc-jemalloc`.
5. **Record.** Write the result under `docs/analysis/measurements/` with the WP9 metadata and the
   derived Host estimate.

## Validation

- Generator determinism test: the same `(nodes, responseBytes, seed)` produces the same digest.
- Equivalence test: full and compact variants produce identical terminal outputs for 100 inputs.
- The equivalence test checks that all decision-input validations succeed and all decoded HTTP
  response scores are present and in range.
- Overhead metric test: with zero injected latency, `criticalPathExternal` is zero; with a single
  fixed-latency call, overhead equals end-to-end latency minus that delay within timer resolution.
- WP9: a trace with a missing node delay or an unresolvable predecessor is counted as incomplete in
  both lanes, and successful-only percentiles exclude failed samples.
- `./scripts/check.sh fast flektor-app-benchmarks`, the TypeScript benchmark typecheck, and
  `./scripts/check.sh docs` for the session records.
- Results are recorded as PERF-00 sessions; a session with rejected offers or unsuccessful requests
  reports the admission rate and states whether the cell is overloaded. Do not record dirty runs.

## Compatibility and performance impact

Benchmark-only. No public API, contract, or runtime change. The fault-server latency header is a
test fixture, not a protocol field.

## Risks and mitigations

- **Synthetic shape differs from real policies.** The generator mix is configurable, and the
  adoption plan converts real policies (phase 0) to calibrate it.
- **Container noise.** Each cell runs three times; the session reports the median run and the spread.
- **Matrix cost.** The default smoke matrix runs in minutes; the full matrix is a manual campaign.

## Rollback

Remove the lanes, generator, and fault-server extension. Recorded sessions remain as history.

## References

- [`host_public_benchmark.rs`](../../apps/benchmarks/benches/host_public_benchmark.rs)
- [PERF-08](RFC-PERF-08-stateless-execution-path.md), [PERF-09](RFC-PERF-09-persisted-payload-ownership.md)
- [Credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
