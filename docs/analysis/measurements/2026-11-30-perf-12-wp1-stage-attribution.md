# Measurement: PERF-12 WP1 B39 stage attribution

- Commits: `f46ab4223cfcb3585df08fe1c930adb8f6637b62` for stage timers and CPU profiles,
  `b4b8c94f8da6b408398f218b89fb5e9e056b52e2` for allocation counts (dirty: false for all runs)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 logical cores, macOS 27.0.1, run directly on the host (no container
  and no cgroup limit)
- Features: `decision-workflow,campaign-metrics` for stage timers and CPU profiles;
  `decision-workflow,campaign-metrics,alloc-count` for allocation counts
- Phase: PERF-12 WP1 attribution (before)

All runs use the `decision_stages` lane: the full B39 graph with 10-KiB responses, executed
sequentially one at a time after 5 warmup executions, with the external HTTP latency set to 1 ms so
that end-to-end time is engine work. Workload digests match the PERF-10 B39 cells of the same size:

| Nodes | Workload digest |
| ---: | --- |
| 40 | `sha256:74ccac3ba8e676a24d7d2e85e52dff9c91de18ac71b10ccf5829c68e30814316` |
| 80 | `sha256:82da4caa165ca9fd2303f43c13a34ba597595b488fdf3e73bca767a0784ea5a2` |
| 120 | `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557` |
| 160 | `sha256:3ac3d96e626b73a877da2027a8c00d12a61fb3ebb4c75cd0089af5a611103fff` |


> **Note (2026-11-30):** these runs used the harness `campaign-metrics` feature, which also enabled
> `flektor-sdk/testing`; the volatile store then records every transition with full before and after
> views, which inflates CPU, view-clone, and commit costs. See the
> [stage timers under load record](2026-11-30-perf-12-wp8-stage-timers-under-load.md).

## Commands

```sh
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 \
FLEKTOR_BENCH_STAGE_SAMPLES=50 FLEKTOR_BENCH_STAGE_WARMUP=5 \
target/release/decision_workflow_benchmark --output target/profiling/perf12-stages-120n-10k.json
```

The same command ran at 40, 80, and 160 nodes. CPU profiles used separate runs of the same lane
with more samples (200 at 120 nodes) and the macOS sampler attached for 30 seconds at a 1-ms
interval (`sample <pid> 30 1 -mayDie`). Allocation counts used a build with `alloc-count` and
`FLEKTOR_BENCH_STAGE_SAMPLES=20`.

A first allocation attempt used the DHAT lane (`decision_load_alloc`, one execution per size). DHAT
captures a backtrace for every allocation; on macOS each unwind step re-reads Mach-O load commands,
and the 40-node execution had not finished after 2 h 26 min and more than 12 h of CPU. It was
stopped and replaced with the backtrace-free counting allocator.

## Results

### Sequential time and CPU

| Nodes | End-to-end p50 ms | p95 ms | max ms | Process CPU ms per execution |
| ---: | ---: | ---: | ---: | ---: |
| 40 | 73.2 | 74.6 | 75.6 | 64.5 |
| 80 | 143.1 | 145.4 | 146.5 | 186.1 |
| 120 | 214.4 | 228.5 | 233.8 | 374.7 |
| 160 | 346.3 | 395.3 | 436.7 | 625.3 |

Scaling slope k (40 → 160 nodes): CPU per execution 1.64; end-to-end p50 1.12; p95 1.20.
End-to-end time grows more slowly than CPU because nodes in one layer run concurrently on the
host's 18 cores. Under the PERF-10 4-vCPU cgroup, CPU is the bound, so the CPU slope is the one
that predicts the container results (PERF-10 measured `k = 1.75` from cgroup CPU at 25/s). At 120
nodes with 100-KiB responses, CPU per execution was 412.9 ms, 10% above the 10-KiB cell.

### CPU profile by category

On-CPU samples exclude idle waits (`__psynch_cvwait`, `__psynch_mutexwait`, `kevent`, and similar).
Each sample is assigned to the first matching category along its stack. Milliseconds per execution
multiply the category share by the CPU per execution from the stage sweep above, so they are
estimates from two separate runs of the same lane.

| Category | Share 40 | Share 120 | Share 160 | ms/exec 120 | Slope k (40 → 160) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Redaction: definition map and plan built per call | 24.2% | 34.4% | 39.0% | 128.9 | 1.98 |
| Other engine job handling | 16.2% | 14.0% | 12.9% | 52.5 | 1.47 |
| View clone on load | 13.4% | 10.1% | 9.5% | 37.8 | 1.39 |
| Planner build and restore | 7.9% | 8.4% | 8.8% | 31.5 | 1.72 |
| Runtime, allocator, and Tokio (unattributed) | 7.2% | 6.4% | 5.6% | 24.0 | — |
| Store commit (other) | 5.7% | 6.3% | 5.4% | 23.6 | 1.60 |
| Tenant activation admit and release | 4.3% | 4.1% | 3.3% | 15.4 | 1.45 |
| Output materialization | 3.1% | 3.7% | 3.7% | 13.9 | 1.77 |
| Retained-payload accounting | 2.0% | 3.0% | 3.7% | 11.2 | 2.08 |
| Store load and claim (other) | 4.0% | 2.8% | 2.4% | 10.5 | — |
| Pins classification | 4.6% | 2.3% | 1.9% | 8.6 | 1.00 |
| Operator execution | 2.4% | 1.6% | 1.2% | 6.0 | — |
| Event emission | 1.0% | 1.2% | 1.2% | 4.5 | — |

On-CPU samples: 19,242 at 40 nodes, 37,963 at 120, and 24,213 at 160.

Redaction is the largest category and the fastest-growing large one. The samples fall in
`definition_map` and `sensitive_field_names` in `engine/runtime/src/policy/redaction.rs`, which
serialize and clone the whole workflow definition to build a `RedactionPlan` on each call. The call
sites in `engine/runtime/src/engine/execution/node/run.rs` and `engine/runtime/src/engine/events.rs`
run per activation and per event, so the cost per execution is O(N × definition size). The LRU
cache in `engine/runtime/src/engine/redaction.rs` stores the definition map, not the plan, and these
paths do not use it. The `redactionNanos` stage timer reports 26.0 ms per execution at 120 nodes
because it covers only part of these call sites; the CPU profile is the measure to use.

### Stage counters

Fastest-growing campaign counters per execution (slope from 40 to 160 nodes):

| Counter | 40 | 120 | 160 | Slope k |
| --- | ---: | ---: | ---: | ---: |
| `laneWaitNanos` | 97.8 ms | 1,513 ms | 3,297 ms | 2.54 |
| `persistNanos` | 121.4 ms | 1,658 ms | 3,540 ms | 2.43 |
| `jobHandlingNanos` | 348.8 ms | 3,610 ms | 7,120 ms | 2.18 |
| `storeLoadTimelineEntries` | 9,038 | 79,010 | 141,200 | 1.98 |
| `viewCloneTimelineEntries` | 1,961 | 16,780 | 29,370 | 1.95 |
| `storeLoadNodes` | 5,653 | 47,910 | 84,540 | 1.95 |
| `nameLookups` | 15,430 | 129,800 | 227,700 | 1.94 |
| `plannerRestoreNanos` | 0.148 ms | 1.18 ms | 2.14 ms | 1.93 |
| `redactionNanos` | 3.2 ms | 26.0 ms | 46.8 ms | 1.93 |
| `storeCommitNanos` | 5.8 ms | 33.9 ms | 57.4 ms | 1.65 |

Time counters add up overlapping intervals across concurrent activations, so they can exceed
end-to-end time. Entry counters with slope near 2 confirm O(N) work per activation: each activation
loads and clones the whole timeline and node set, and looks up node names linearly.
`laneWaitNanos` grows fastest: activations of the same execution wait on its lane while another
activation loads or commits. The CPU profile shows the matching blocked time in
`ExecutionClaimsAndGatesStore::claim`, `ExecutionJournalStore::load`, and the heartbeat's
`renew_claim`, all on the per-execution shard; it costs wall time, not CPU.

### Allocations

| Nodes | Bytes allocated per execution | Blocks per execution | Bytes per block | Peak live bytes |
| ---: | ---: | ---: | ---: | ---: |
| 40 | 209.2 MiB | 1,545,364 | 142 | 394.4 MiB |
| 80 | 642.4 MiB | 5,019,163 | 134 | 1,222.9 MiB |
| 120 | 1,293.5 MiB | 10,250,385 | 132 | 2,420.9 MiB |
| 160 | 2,158.2 MiB | 17,331,255 | 131 | 4,059.9 MiB |

Scaling slope k (40 → 160 nodes): bytes 1.68, blocks 1.74, peak live bytes 1.68.

At 120 nodes an execution allocates about 85,000 blocks and 11 MiB per node, mostly small blocks of
about 130 bytes, consistent with JSON `Value` maps being built and dropped per activation. Counts
are process-wide and include the in-process fault server. Peak live bytes are measured across the
20 sequential executions and include state retained from earlier executions, so they are not a
per-execution footprint.

The counting allocator does distort timing: CPU per execution in the counting build was 212.6,
727.1, 1,495.7, and 2,450.3 ms, about four times the uncounted run, likely from cache-line
contention on the shared atomic counters. Use these runs for allocation counts only.

## Interpretation

- Every major category grows faster than linearly with node count; none is below `k = 1.2`.
- Redaction is the only WP1 candidate that meets both thresholds by a wide margin (34% of CPU at 120
  nodes, `k ≈ 2`). Building the `RedactionPlan` once per registered definition and reusing it at the
  per-activation and per-event call sites removes about a third of CPU at 120 nodes and 39% at 160.
- View clone on load (10%, `k = 1.39`) and planner build and restore (8.4%, `k = 1.72`) are the next
  candidates. Together with the linear node lookups and timeline scans they correspond to PERF-13
  WP2–WP4 and PERF-12 WP2–WP3.
- Retained-payload accounting is small at 10 KiB (3%) but grows fastest (`k = 2.08`) and with
  response size; WP5 stays a candidate for the 50–100-KiB cells.
- Allocation volume (1.3 GiB per 120-node execution) grows with the same slope as CPU, so removing
  the per-activation copies should reduce both.

Raw files: `target/profiling/perf12-stages-{40,80,120,160}n-10k.json`,
`target/profiling/perf12-stages-120n-100k.json`, `target/profiling/perf12-profile-run-120n.json`,
`target/profiling/perf12-sample-{40,120,160}n-10k.txt`, and
`target/profiling/perf12-alloc-{40,80,120,160}n-10k.json`.

Verdict: confirmed. Per-activation work proportional to N makes CPU per execution grow with
`k = 1.64` on the host, and redaction is the largest attributed share. These are single runs per
size on macOS, not under the PERF-10 Linux cgroup.
