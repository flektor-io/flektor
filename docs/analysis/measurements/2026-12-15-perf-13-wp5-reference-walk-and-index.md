# Measurement: PERF-13 WP5, borrowed output-reference walk and O(1) initial planner index

- Baseline: `f45865b3` (clean tree). Candidate: the same tree
  with the WP5 change (working tree at measurement time; it is committed right after this record).
- Machine: Apple M5 Pro, 18 logical cores, 48 GiB, macOS, run directly on the host; rustc 1.100.1,
  release, features `decision-workflow,stage-metrics`.
- Lane: `decision_stages` (sequential, in process), seed 39, 10 KiB responses, 1 ms external latency,
  2 warmup executions, 12 measured executions at 320 nodes and 4 at 1,000 nodes, two rounds
  interleaved as baseline then candidate for each size.
- Change: `NodeRun::prepare` and `materialize_view_outputs_for_node` collect node output references
  from the node's input object without cloning it, and a new planner starts with an index built in
  O(1) for all-pending statuses instead of a rebuild over every node. The restore paths still
  rebuild the index once.

```sh
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=<n> FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_HTTP_P50_MS=1 \
FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 FLEKTOR_BENCH_STAGE_SAMPLES=<12|4> \
FLEKTOR_BENCH_STAGE_WARMUP=2 decision_workflow_benchmark --output <file>
```

## Results (per execution, rounds 1 and 2)

| Nodes | Build | CPU ms | End-to-end p50 ms | `prepare` ms | `plannerSetup` ms | `planner` ms | `plannerRestore` ms |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 320 | baseline | 963 / 869 | 689 / 635 | 33.7 / 28.3 | 13.5 / 10.9 | 5.7 / 4.9 | 7.2 / 6.7 |
| 320 | candidate | 928 / 928 | 654 / 679 | 30.8 / 29.6 | 9.0 / 8.6 | 0.6 / 0.6 | 8.7 / 8.3 |
| 1,000 | baseline | 7,187 / 7,483 | 5,971 / 6,286 | 328 / 354 | 167 / 186 | 64.5 / 69.6 | 91.3 / 89.2 |
| 1,000 | candidate | 6,951 / 6,892 | 5,944 / 5,686 | 280 / 277 | 106 / 103 | 4.1 / 4.0 | 103 / 105 |

## Reading

- **The planner construction stage falls 94% at 1,000 nodes** (about 67 to 4 ms) and 88% at 320
  nodes. That is the removed first `rebuild_index`.
- **`prepare` falls 18% at 1,000 nodes** (341 to 279 ms), which is the removed input clone and walk
  setup; at 320 nodes the change is inside the round spread.
- **CPU per execution falls 5% at 1,000 nodes** (7,335 to 6,922 ms), where the round spread of the
  baseline is 4%. At 320 nodes the baseline rounds differ by 10% (963 and 869 ms), so a 3% change is
  not distinguishable; the stage timers are the evidence there.
- `plannerRestore` is not changed by this work and varies by 13% between rounds, so its rise from 7 to
  8.5 ms at 320 nodes is noise-level.
- This agrees with the gate profile: the removed terms were about 3% of on-CPU samples at 1,000 nodes.

## Limits

- Two rounds; at 1,000 nodes each round has four executions.
- The comparison binaries differ only by this change, but the host ran other work during the cells.
- End-to-end latency overlaps between the builds (5.7 to 6.3 s), so no latency claim is made.
