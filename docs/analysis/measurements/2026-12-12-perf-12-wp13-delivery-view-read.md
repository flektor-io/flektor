# Measurement: PERF-12 WP13 (delivery reads without the full view)

**Status:** Improved. The worker reads only the delivery facts (status, definition handle, and
deployment pin) before and after each job instead of cloning the complete `ExecutionView` twice. It
loads the full view only when the execution is terminal. In two interleaved rounds per size, the B39
store load stage is 33% and 40% shorter at 40 nodes and 37% and 41% shorter at 120 nodes. Process CPU
per execution is 11% and 15% lower at 120 nodes, more than the run-to-run range of about 6% recorded
for the same cell in the [WP5 record](2026-12-12-perf-12-wp5-accounted-payload-bytes.md).

## Source and environment

- Baseline: commit `96e8d252f` (PERF-12 WP5 step 1). Candidate: the same commit plus the change
  below, uncommitted when measured. Both binaries ran from a directory outside the repository, so
  the reports show `git.commit: null`; the source is identified here instead.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, target `aarch64-apple-darwin`, release profile
- Machine: Apple M5 Pro, 18 logical cores, macOS 27.0.1 (native, no container)
- Features: `decision-workflow,stage-metrics`
- Workload: revision `perf10-decision-workflow-v1`; workload digest at 120 nodes
  `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`, the same as in the WP5
  record
- Command, per cell, with the cells interleaved as round 1 and 2 × 40 then 120 nodes × baseline then
  candidate:

```bash
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=$n FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_HTTP_P50_MS=1 \
FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 FLEKTOR_BENCH_STAGE_SAMPLES=50 \
FLEKTOR_BENCH_STAGE_WARMUP=5 ./decision_workflow_benchmark --output <cell>.json
```

## Change

- `ExecutionJournalStore::load_delivery_view` (doc-hidden, additive) returns an
  `ExecutionDeliveryView`. Its default derives the view from `load`, so remote and PostgreSQL stores
  keep their current reads. The volatile store builds it under the entry lock without cloning the
  view.
- `ExecutionDeliveryView::from_view` validates incidents as a delivery load does, and keeps the
  status, the `Arc` definition handle, and the deployment pin.
- `process_delivery` uses the delivery view for placement and for the status before and after the
  job. It loads the full view only when the status after the job is terminal, for deferred jobs and
  the terminal callback.
- A delivery view read adds its time to the store load stage but no timeline entries or nodes,
  because it copies neither. The loads inside job handling are unchanged.

## Results

Per execution, mean of 50 samples after 5 warmup executions.

| Nodes | Round | Build | Store load ms | Loaded timeline entries | Worker dispatch ms | Process CPU ms | End-to-end p50 ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 40 | 1 | baseline | 29.24 | 9,173 | 10.57 | 48.40 | 72.56 |
| 40 | 1 | candidate | 19.54 | 5,636 | 5.24 | 46.74 | 73.19 |
| 40 | 2 | baseline | 27.78 | 9,095 | 10.38 | 44.64 | 72.89 |
| 40 | 2 | candidate | 16.60 | 5,634 | 4.81 | 40.38 | 72.85 |
| 120 | 1 | baseline | 92.84 | 79,567 | 31.31 | 221.12 | 214.65 |
| 120 | 1 | candidate | 58.54 | 48,887 | 16.21 | 196.26 | 213.69 |
| 120 | 2 | baseline | 88.60 | 79,626 | 31.61 | 211.90 | 214.69 |
| 120 | 2 | candidate | 52.60 | 48,898 | 14.70 | 180.34 | 214.82 |

Loaded timeline entries fall by 39% at both sizes, which is the share of full view loads that the
worker no longer makes. End-to-end latency is set by the fixed HTTP latency and does not change.

Verdict: improved (store load stage and CPU per execution at 120 nodes).

## Tests

- `flektor-contracts`: the delivery view carries the status, definition handle, and deployment pin;
  it rejects an incident from another execution; the default port method derives it from `load` and
  returns `None` for a missing execution.
- `flektor-runtime`: the volatile override matches a view derived from `load` and makes no load.
- Existing worker, Host, and SDK suites cover placement blocking, deferred jobs, and the terminal
  callback (`flektor-runtime` 1,190, `flektor-host` 1,139, and `flektor-sdk` 478 tests passed).

## Limits

- Candidate measured uncommitted; native macOS only; no container or `decision_load` cell.
- The full view loads in `handle_job` and in the Host terminal monitor remain (WP10).
