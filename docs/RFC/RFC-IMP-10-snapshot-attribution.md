# RFC IMP-10 · Measure the cost of detaching shared execution state

**Closed, negative result · P1 · M · Runtime and benchmarks · No product change**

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

## Implementation record

Measured on 2026-12-26 at `4459660`.

### Decision

No layout change is adopted and no product code changes. Detaching the three shared containers is a
measurable share of allocation on long graphs: 21.9 % of allocated bytes at 320 nodes and 5 % at 40
nodes. One private prototype removed more than that share in bytes, but process CPU and latency
stayed within run-to-run variation, and resident memory after drain rose on the smaller graphs. The
acceptance rule rejects a change when CPU or bytes stay within noise, so the experiment is closed.
The probe, the prototype and the harness changes were discarded.

### Reproduction

- Host: cloud virtual machine, 4 vCPUs (Intel Xeon, 2.10 GHz), 15 GiB, Ubuntu 24.04, kernel 6.18.
- Build: Rust 1.100.1, release profile, `--locked`, features
  `decision-workflow,stage-metrics,alloc-count`. Allocator: the system allocator behind the
  benchmark's counting allocator.
- Lane: `decision_stages`, sequential, 1 ms external latency, 3 warmup and 15 measured executions
  per run, 5 runs per cell and binary. The order of the binaries alternated between rounds.

```sh
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=320 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 \
FLEKTOR_BENCH_STAGE_SAMPLES=15 FLEKTOR_BENCH_STAGE_WARMUP=3 \
cargo run --release --locked -p flektor-app-benchmarks \
  --features decision-workflow,stage-metrics,alloc-count --bin decision_workflow_benchmark -- \
  --output target/profiling/imp10-320n.json
```

Three binaries were compared:

- **Untouched**: product code at `4459660`. The harness also accepted a 10-node graph, accepted a
  failing run, and reported live heap and resident memory before and after Host close.
- **Probe**: the untouched binary plus counters around each first write that copied a shared node
  map, timeline vector or JSON state map. A thread-local allocation counter attributed bytes and
  blocks to each copy. Cloning a shared handle was not counted.
- **Prototype**: the untouched binary plus one change inside `Timeline`. A first write to shared
  entries copied them with room for eight more, so the appends that follow did not reallocate.

The failing cells used the fault server that returns HTTP 500 for every third route.

Workload digests match across binaries and rounds. For 40, 80, 160 and 320 nodes with 10,240-byte
responses they are the digests recorded in `scripts/config/perf-gates.json`. The allocation figures
in that file, and the ones quoted above under "Problem and evidence", do not reproduce at
`4459660`: the untouched binary allocates 107.8 MB at 40 nodes (gate: 155.8 MB) and 1,510.9 MB at
320 nodes (gate: 3,689.4 MB). The 40-node figure is close to the one in
[PERF-02](RFC-PERF-02-transition-state.md). The gate was not reset.

[IMP-10-measurements.csv](IMP-10-measurements.csv) holds one row per run, 165 in total. Per-run
values are means over the measured executions, except peak live heap and the latency percentiles.

### Untouched binary

Median of five runs with minimum and maximum. MB is 10⁶ bytes, except RSS, which is KiB / 1,000.

| Nodes / response | Allocated MB | Blocks (thousands) | Peak live MB | CPU ms | p50 ms | Live MB after drain | RSS MB after drain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 / 10 KiB | 26.5 [26.5–26.5] | 129.6 [129.4–129.8] | 15.6 [15.5–15.9] | 45 [44–49] | 23 [23–26] | 1.47 [1.47–1.47] | 64 [62–64] |
| 40 / 10 KiB | 107.8 [107.7–108.0] | 529.9 [529.1–530.9] | 35.6 [34.7–36.8] | 197 [188–209] | 100 [93–105] | 1.93 [1.93–1.93] | 85 [82–87] |
| 80 / 10 KiB | 240.4 [240.3–240.9] | 1,165.6 [1,164.6–1,170.0] | 59.2 [59.0–59.8] | 408 [401–427] | 209 [205–225] | 2.56 [2.56–2.56] | 112 [111–113] |
| 160 / 10 KiB | 572.8 [572.0–574.4] | 2,674.0 [2,664.8–2,686.2] | 104.3 [103.9–105.0] | 922 [865–942] | 514 [482–546] | 3.79 [3.79–3.79] | 167 [165–170] |
| 320 / 10 KiB | 1,510.9 [1,509.9–1,511.4] | 6,656.1 [6,644.8–6,659.5] | 191.0 [190.0–191.1] | 2,206 [2,157–2,334] | 1,385 [1,330–1,471] | 6.27 [6.27–6.27] | 273 [268–275] |
| 80 / 50 KiB | 252.5 [252.2–252.8] | 1,165.6 [1,163.0–1,168.2] | 68.1 [67.9–69.0] | 406 [394–443] | 211 [202–238] | 2.56 [2.56–2.56] | 121 [121–123] |
| 80 / 100 KiB | 268.8 [268.3–269.2] | 1,165.8 [1,164.4–1,168.7] | 79.7 [79.4–80.1] | 420 [404–424] | 219 [205–225] | 2.56 [2.56–2.56] | 133 [131–134] |
| 160 / 50 KiB | 596.9 [595.3–598.1] | 2,672.7 [2,659.4–2,681.9] | 122.6 [122.4–123.2] | 905 [884–963] | 504 [492–555] | 3.79 [3.79–3.79] | 185 [183–186] |
| 160 / 100 KiB | 629.9 [628.8–631.0] | 2,673.3 [2,665.7–2,684.1] | 146.1 [145.7–146.2] | 903 [866–963] | 520 [486–556] | 3.79 [3.79–3.79] | 200 [199–206] |
| 40 / 10 KiB / failing | 107.7 [107.5–108.0] | 527.8 [526.3–528.9] | 34.6 [33.4–35.7] | 191 [186–196] | 95 [91–98] | 2.11 [2.11–2.11] | 85 [83–86] |
| 160 / 10 KiB / failing | 572.1 [570.7–573.8] | 2,660.7 [2,652.6–2,679.6] | 103.8 [103.2–104.3] | 892 [871–981] | 505 [488–576] | 3.97 [3.97–3.97] | 167 [163–168] |

### Attribution

Per execution: detachments / prior elements / allocated bytes (share of all allocated bytes).
Prior elements of the JSON state are top-level keys, not the entries of nested objects.

| Nodes / response | Node map | Timeline entries | JSON state |
| --- | ---: | ---: | ---: |
| 10 / 10 KiB | 24 / 185 / 0.1 MB (0.5 %) | 24 / 316 / 0.2 MB (0.8 %) | 27 / 133 / 0.1 MB (0.5 %) |
| 40 / 10 KiB | 90 / 2,512 / 2.0 MB (1.8 %) | 90 / 4,353 / 2.9 MB (2.7 %) | 108 / 541 / 1.4 MB (1.3 %) |
| 80 / 10 KiB | 188 / 9,763 / 7.2 MB (3.0 %) | 188 / 17,228 / 11.7 MB (4.8 %) | 220 / 1,100 / 4.2 MB (1.7 %) |
| 160 / 10 KiB | 382 / 37,568 / 29.3 MB (5.1 %) | 382 / 66,948 / 45.3 MB (7.9 %) | 437 / 2,183 / 12.0 MB (2.1 %) |
| 320 / 10 KiB | 775 / 148,345 / 117.9 MB (7.8 %) | 775 / 266,530 / 180.5 MB (11.9 %) | 875 / 4,374 / 32.3 MB (2.1 %) |
| 80 / 50 KiB | 188 / 9,730 / 7.2 MB (2.9 %) | 188 / 17,166 / 11.6 MB (4.6 %) | 219 / 1,094 / 4.2 MB (1.7 %) |
| 80 / 100 KiB | 187 / 9,723 / 7.2 MB (2.7 %) | 187 / 17,137 / 11.6 MB (4.3 %) | 219 / 1,093 / 4.1 MB (1.5 %) |
| 160 / 50 KiB | 382 / 37,489 / 29.3 MB (4.9 %) | 382 / 66,854 / 45.3 MB (7.6 %) | 436 / 2,179 / 11.8 MB (2.0 %) |
| 160 / 100 KiB | 382 / 37,471 / 29.3 MB (4.7 %) | 382 / 66,855 / 45.3 MB (7.2 %) | 437 / 2,187 / 11.8 MB (1.9 %) |
| 40 / 10 KiB / failing | 90 / 2,504 / 1.9 MB (1.8 %) | 90 / 4,331 / 2.9 MB (2.7 %) | 108 / 540 / 1.4 MB (1.3 %) |
| 160 / 10 KiB / failing | 382 / 37,540 / 29.3 MB (5.1 %) | 382 / 66,923 / 45.3 MB (7.9 %) | 437 / 2,187 / 12.0 MB (2.1 %) |

The detached bytes do not change with response size at 80 or 160 nodes, so these copies do not
include the node outputs. Probe overhead against the untouched binary, median of the paired
differences with their range:

| Nodes / response | Allocated bytes | CPU | p50 |
| --- | ---: | ---: | ---: |
| 10 / 10 KiB | +0.0 % [−0.1, +0.2] | +1.4 % [+0.0, +5.9] | +1.3 % [−4.3, +4.1] |
| 40 / 10 KiB | +0.1 % [−0.1, +0.2] | +0.4 % [−0.3, +7.1] | +1.5 % [−1.8, +10.0] |
| 80 / 10 KiB | +0.1 % [−0.3, +0.1] | +0.7 % [−5.4, +3.6] | +1.2 % [−7.8, +5.7] |
| 160 / 10 KiB | −0.1 % [−0.2, +0.1] | −1.1 % [−3.1, +2.4] | −1.2 % [−4.7, +2.6] |
| 320 / 10 KiB | +0.1 % [−0.1, +0.1] | −4.3 % [−5.8, −1.6] | −4.1 % [−8.3, −1.3] |
| 80 / 50 KiB | −0.0 % [−0.1, +0.0] | +2.5 % [−2.7, +5.4] | +0.9 % [−4.3, +7.1] |
| 80 / 100 KiB | −0.1 % [−0.2, +0.2] | +0.3 % [−1.5, +4.0] | +0.6 % [−0.1, +4.0] |
| 160 / 50 KiB | +0.1 % [−0.1, +0.3] | +0.2 % [−3.0, +2.0] | −1.2 % [−5.9, +3.7] |
| 160 / 100 KiB | −0.1 % [−0.3, +0.1] | +3.5 % [−5.1, +12.1] | +3.6 % [−8.4, +16.9] |
| 40 / 10 KiB / failing | +0.1 % [−0.1, +0.2] | +1.8 % [−3.7, +2.1] | −0.4 % [−4.3, +4.2] |
| 160 / 10 KiB / failing | +0.0 % [−0.1, +0.2] | −2.1 % [−2.6, −0.1] | −1.8 % [−5.0, −0.7] |

### Endpoints

| ln(320 nodes / 40 nodes) | Untouched | Prototype |
| --- | ---: | ---: |
| Allocated bytes | 2.64 | 2.44 |
| Blocks | 2.53 | 2.53 |
| Peak live bytes | 1.68 | 1.67 |
| Process CPU | 2.41 | 2.38 |
| p50 end to end | 2.63 | 2.60 |
| Node map detached bytes | 4.10 | — |
| Timeline detached bytes | 4.11 | — |
| JSON state detached bytes | 3.11 | — |

### Timeline prototype

Paired difference against the untouched binary, median and range. Negative values are lower.

| Nodes / response | Allocated bytes | Peak live | CPU | p50 | RSS after drain |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 / 10 KiB | −1.2 % [−1.3, −1.0] | +1.3 % [−3.1, +2.1] | −4.1 % [−5.6, +10.6] | +1.7 % [−2.7, +8.6] | +9.7 % [+9.4, +11.2] |
| 40 / 10 KiB | −4.7 % [−4.8, −4.5] | −3.8 % [−8.6, +2.1] | +1.0 % [−2.9, +4.9] | −1.3 % [−4.1, +6.7] | +4.9 % [+3.1, +9.4] |
| 80 / 10 KiB | −8.5 % [−8.9, −8.4] | −3.7 % [−3.8, −2.4] | +1.5 % [−1.7, +11.1] | +3.9 % [−4.5, +13.8] | +4.2 % [+0.0, +5.3] |
| 160 / 10 KiB | −14.3 % [−14.4, −14.3] | −4.5 % [−5.8, −3.9] | +0.6 % [−0.9, +3.4] | +1.4 % [−2.2, +4.9] | +0.4 % [−1.6, +3.4] |
| 320 / 10 KiB | −21.8 % [−21.8, −21.7] | −4.9 % [−5.2, −4.2] | −4.0 % [−8.0, −0.3] | −4.5 % [−12.5, −1.1] | −2.8 % [−3.3, +0.1] |
| 80 / 50 KiB | −8.2 % [−8.3, −8.0] | −2.9 % [−4.7, −1.8] | +0.5 % [−3.3, +4.9] | −1.1 % [−7.5, +6.3] | +3.7 % [+1.7, +4.0] |
| 80 / 100 KiB | −7.6 % [−7.8, −7.3] | −3.1 % [−3.4, −2.4] | +0.3 % [−3.5, +5.5] | +0.5 % [−4.9, +6.2] | +3.0 % [+1.5, +5.5] |
| 160 / 50 KiB | −13.7 % [−13.8, −13.5] | −3.8 % [−4.5, −3.2] | −0.2 % [−2.0, +5.3] | −0.5 % [−4.6, +7.0] | +0.5 % [−0.1, +2.1] |
| 160 / 100 KiB | −13.0 % [−13.1, −12.8] | −3.3 % [−3.6, −2.9] | +2.7 % [−7.9, +3.8] | +3.8 % [−11.1, +5.2] | +3.2 % [−0.3, +4.3] |
| 40 / 10 KiB / failing | −4.8 % [−4.9, −4.6] | +0.7 % [−4.9, +1.6] | +1.1 % [−3.1, +5.9] | +4.2 % [−2.3, +6.0] | +4.9 % [+4.8, +9.1] |
| 160 / 10 KiB / failing | −14.3 % [−14.3, −14.1] | −4.8 % [−5.0, −4.6] | −0.9 % [−5.1, +0.5] | −2.5 % [−7.4, +0.4] | +1.6 % [−1.0, +2.7] |

The prototype saves more bytes than the probe attributes to timeline copies (329 MB against 180 MB
at 320 nodes). The likely reason is that an exact-size copy reallocates on its first append, outside
the probe's window. This explanation was not measured separately. The block count does not change
in a visible way, because the number of copies stays the same.

At 10, 40 and 80 nodes RSS after drain was 3 % to 10 % higher with the prototype, while live heap
after drain was equal. The cause was not isolated.

### Correctness

- `decision_differential`, untouched against prototype: 12 cells (40, 80 and 160 nodes, full and
  compact graphs, succeeding and failing) with 10 seeds each. All 120 digests of status, revision,
  output, error code and stored view are identical.
- `cargo test --locked -p flektor-contracts -p flektor-runtime` with the prototype: 2,866 passed,
  0 failed, 4 ignored. This includes the existing replay, compensation and transition delta tests.
  Their names match 48, 39 and 34 passing tests respectively.
- Transition deltas and replay were checked by those tests, not by a separate comparison of the two
  binaries.

### Follow-up, not part of this RFC

- A later change could still reserve append room when the timeline is copied if allocation volume
  becomes the target. It touches no public type. It needs its own measurement, including resident
  memory on small graphs with the service allocator.
- Sharing individual nodes or timeline entries would change public snapshot types and needs a
  separate design. This record does not justify one.
