# Measurement: PERF-12 WP5 step 1 (store accounted payload bytes)

**Status:** Improved store commit stage, no CPU claim. Storing the retained-payload bytes charged for
each volatile view and queued job removes the reserialization of the previous view on every commit
and the job size recomputation on dequeue. In two interleaved rounds per size, the B39 store commit
stage is 12% and 13% shorter at 40 nodes and 21% and 10% shorter at 120 nodes than the baseline of
the same round. Process CPU per execution moves in both directions by less than the run-to-run range
(about 6% at 120 nodes), so no CPU effect is claimed.

## Source and environment

- Source commit: `dee29610b6935f590f6e91f407793ba8fbbdfd95` (`dirty: true` in every cell). Both
  builds carry the B39 repair: the benchmark installs the HTTP, validation, and decision packages
  and registers the HTTP provider through `HostComposition::register_connector_provider` with the
  Host egress authorizer. Since ARCH-01 removed the automatic first-party connector profile from
  the SDK builder, B39 failed on `dev` with `FLEKTOR.CAPABILITY.MISSING`. The candidate build also
  carries the WP5 step 1 change below; the baseline build does not.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, target `aarch64-apple-darwin`, release profile
- Machine: Apple M5 Pro, 18 logical cores, macOS 27.0.1 (native, no container)
- Features: `decision-workflow,stage-metrics`
- Workload: revision `perf10-decision-workflow-v1`, workload digest
  `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`
- Command, per cell, with the cells interleaved as round 1 and 2 × baseline then candidate × 40 then
  120 nodes:

```bash
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=$n FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_HTTP_P50_MS=1 \
FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 FLEKTOR_BENCH_STAGE_SAMPLES=50 \
FLEKTOR_BENCH_STAGE_WARMUP=5 ./decision_workflow_benchmark --output <cell>.json
```

The `README` rule against recording dirty before and after runs is relaxed here because the
candidate cannot be committed before PERF-12 closes and the baseline depends on the B39 repair.
Both builds start from the same commit and differ only in the change below. A clean rerun at the
landed commits remains open.

## Change

- `ExecutionEntry` stores `accounted_payload_bytes`, the bytes charged to `RetainedPayloadBudget`
  for its view. A commit replaces that stored value with the new view size instead of serializing
  the previous view again. Purge and restore release or replace the stored value.
- `QueuedJob` stores its `payload_bytes`. The start path computes the job sizes once
  (`JobPayloadBytes::for_jobs`) for both the reservation and the queue. Dequeue and execution
  removal release the stored value instead of serializing each job again.
- In-place view changes outside a commit (claims, pending gate holds and releases) are not charged.
  Before the change the budget released the size of the view as it stood at commit time, so those
  changes caused drift between charged and released bytes. Now the budget equals the sum of the
  stored values at every point.

## Results

Per execution, mean of 50 samples after 5 warmup executions.

| Nodes | Round | Build | Store commit ms | Process CPU ms | Persist ms | End-to-end p50 ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 40 | 1 | baseline | 5.40 | 52.68 | 92.91 | 73.16 |
| 40 | 1 | candidate | 4.77 | 50.38 | 89.84 | 73.14 |
| 40 | 2 | baseline | 5.65 | 54.36 | 98.53 | 73.58 |
| 40 | 2 | candidate | 4.91 | 52.38 | 92.42 | 73.51 |
| 120 | 1 | baseline | 31.11 | 244.28 | 1,125.37 | 216.11 |
| 120 | 1 | candidate | 24.55 | 222.82 | 997.65 | 215.76 |
| 120 | 2 | baseline | 29.05 | 230.88 | 1,046.01 | 215.23 |
| 120 | 2 | candidate | 26.06 | 238.28 | 1,079.43 | 215.70 |

The store commit stage is 120 commits per execution at 120 nodes and 40 at 40 nodes in every cell.
End-to-end latency is set by the fixed HTTP latency and does not change.

Verdict: improved (store commit stage); CPU: no change distinguishable from noise.

## Tests

`retained_payload_budget_matches_accounted_views_and_jobs_after_every_commit` runs 1,000 seeds with
random events, start jobs, commit sizes, and interleaved claims. After every commit it checks that
the stored bytes equal a full serialization of the stored view and that the budget equals the
stored view bytes plus the queued job bytes; after the jobs are received and acknowledged, the
budget equals the view bytes, and it reaches zero after purge.

## Limits

- Dirty source in both builds; the clean rerun is open (see above).
- Native macOS only; the container cells used for PERF-12 WP11 were not repeated.
- The second WP5 step (a running total checked by a differential test against a full recomputation)
  is not done.
