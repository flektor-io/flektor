# Measurement: tenant record conflicts under overload and the 120-node 30-minute cell

**Status:** The overload `EXECUTION_CONFLICT` errors come from the tenant flow-control record, not
from `Engine::commit_with_lane`. A backoff for persistent conflicts on that record reduced them from
7–11 per 10-minute cell to 0–1 at the compact 100/s target, with no measured cost at 50/s. It does
not remove them. The 120-node cell at 10/s for 1,800 seconds passes the memory and stability gates
but fails the p99 gate. No capacity claim is made.

## Source and environment

- Source commits, all `dirty: false`: `e3735870` (baseline and 120-node cell), `437c1193` (first
  backoff), and `b629990c` (tuned backoff). `437c1193` and `b629990c` were squashed into the commit
  that adds the backoff to `dev`, whose `engine/adapters/src/flow_control.rs` is the same as
  `b629990c`'s.
- Toolchain, host, container limits, Host configuration, workloads, command, and HTTP destination
  settings (no spacing, 64 concurrent requests) are those of the
  [per-pod gate record](2026-12-05-perf-12-per-pod-gate-and-120n.md).
- The host also ran unrelated Rust builds. Its one-minute load average, sampled before and after
  each cell, is listed where it matters; only interleaved cells are compared for latency.

## Cause of the conflicts

The [per-pod gate record](2026-12-05-perf-12-per-pod-gate-and-120n.md) attributed the conflicts to
the commit loop's retries. That attribution is corrected here. Every start calls
`admit_tenant_execution` and every terminal commit calls `release_tenant_execution`. Both go through
`StateBackedFlowControlStore::update_tenant_record`
([flow control](../../../engine/runtime/src/adapters/flow_control.rs)), which reads, changes, and
compare-and-sets one record per organization, holding its in-flight executions and usage buckets.
The record is written even when no quota is configured, because `GetTenantUsage` reads its counters.
Before the change, a conflicting compare-and-set retried at once, up to `MAX_CAS_ATTEMPTS = 16`, and
then returned `CoreError::ExecutionConflict`, which the transport returns as HTTP 400 with the
retryable `EXECUTION_CONFLICT` code.

The change keeps the first eight retries immediate and waits a decorrelated, jittered 0.5–5 ms
between later attempts, at most 40 ms per update. The attempt bound, the record, and quota semantics
are unchanged.

## Compact cell at the 100/s target

| Commit | Offers/s | Admitted / client-rejected | Successes / errors | Successes/s | Overhead p50 / p95 / p99 ms | Cores | CPU s/success | Load before / after |
| --- | ---: | --- | --- | ---: | --- | ---: | ---: | --- |
| `cfd55b27`, before | 88.328 | 50,305 / 2,692 | 50,298 / 7 | 83.517 | 2,108.4 / 2,273.4 / 2,578.0 | 3.80 | 0.0455 | not recorded |
| `437c1193`, 1–50 ms after every conflict | 99.993 | 47,370 / 12,626 | 47,370 / 0 | 78.667 | 2,281.5 / 2,531.3 / 2,661.2 | 3.57 | 0.0454 | not recorded |
| `b629990c`, tuned | 91.858 | 51,286 / 3,829 | 51,285 / 1 | 85.176 | 2,072.0 / 2,225.7 / 2,322.6 | 3.79 | 0.0445 | 2.06 / 4.63 |

The `cfd55b27` row is from the [destination-limit record](2026-12-05-perf-12-wp8-http-destination-compact-knee.md);
the diagnostic rerun at `e046ce72` had 11 conflicts. The one remaining error at `b629990c` is
`EXECUTION_CONFLICT`. The tuned cell reports `generatorRateLimited: true` and 118 throttled periods.
Every cell is CPU-bound, so these are overload cells, not capacity figures.

## Compact cell at 50/s, interleaved

Cells ran in the order A1, B1, A2, B2, each 600 seconds, to separate the change from host load.

| Cell | Commit | Successes / errors | Overhead p50 / p95 / p99 ms | Cores | CPU s/success | Load before / after |
| --- | --- | --- | --- | ---: | ---: | --- |
| A1 | `e3735870` | 30,000 / 0 | 15.4 / 21.3 / 23.3 | 1.45 | 0.0290 | 3.15 / 3.01 |
| B1 | `b629990c` | 30,000 / 0 | 15.8 / 21.7 / 23.7 | 1.43 | 0.0286 | 3.01 / 2.60 |
| A2 | `e3735870` | 30,000 / 0 | 15.4 / 21.2 / 23.0 | 1.36 | 0.0272 | 2.60 / 2.93 |
| B2 | `b629990c` | 30,000 / 0 | 15.4 / 21.3 / 23.1 | 1.36 | 0.0272 | 2.93 / 2.27 |

The difference between commits is within the difference between repetitions. Two earlier
non-interleaved 50/s cells, `437c1193` with p99 598.3 ms and `e3735870` with p99 97.9 ms, ran while
the host was compiling and are excluded from comparison: the baseline's own p99 was four times its
interleaved value.

## 120-node cell at 10/s for 1,800 seconds

At `e3735870`, with the same destination limits:

| Gate | Result | Threshold |
| --- | --- | --- |
| Successes / errors | 17,965 / 0 (offered 10.0/s, 35 client rejections) | no Host errors |
| Successful overhead p50 / p95 / p99 | 40.7 / 73.0 / 1,685.8 ms | p99 below 200 ms (**fails**) |
| RSS over the last half | range 2.52% (30 samples) | at most 10% |
| Successes by third | 5,979 / 5,983 / 6,001 (ratio 1.0037) | at least 0.95 |
| Generator | not rate-limited; client rejection ratio 0.0019 | not limited |

The cell used 2.44 cores and 0.2447 CPU-s per success including the generator and the fault server
(51.5 CPU-s), with 4 throttled periods. Process RSS was 1,158.4 MiB at start, 1,268.1 MiB at peak and
1,209.7 MiB at stop. The p95 is low and the p99 is not, so a small share of executions waits seconds;
this record does not identify where.

## Raw reports

Kept under the ignored `target/profiling/knee/` directory. SHA-256:

- `e3735870` 120-node 10/s 1,800 s: `f6e9635601a92f35463f83be0622b19b7a8f5549b61e8a20893eceb801bf8c75`
- `437c1193` 100/s: `6733cae520a95d8d806bf2e14b16950cb2abbaf1ef03a1b0efec7363a2321c07`
- `b629990c` 100/s: `08a5604bdf121e1530751745b45f7561e5a45b1cb922546133b0f5f031d07c39`
- A1: `f2467a28d02dac64802ffb31ad95870f0deef6beaac387ff915e8fad4a0804cb`
- B1: `0dd922adab25753b0ea171f6304a19415a0c6440e4d22332a03c46eca70d114b`
- A2: `022d2cc1365d6606066552705122aee8f62e98c85f4ca5d2f12322c3fea2cb12`
- B2: `009b8ac28e09cd528c61583671f0d3ea1a061706a35cc58408662222891ad4ab`
- Excluded `437c1193` 50/s: `d4a0b59ed261ed3767ae9e12834d21608dac4c412fe0a8da029d33c9a131d8ac`
- Excluded `e3735870` 50/s: `580124369a6f6cd71fe275571ddfb73c02428dbe076f736af816fe7a60395669`

## Follow-ups

- Removing the conflicts under saturation needs the start and terminal paths to stop sharing one
  record per organization, for example by moving usage counters off it. `GetTenantUsage` and
  per-organization quota overrides depend on that record, so this is a design change.
- Whether a retryable conflict should map to `ControlErrorCode::Conflict` (HTTP 409) instead of 400
  is still open; it is a transport contract change under feature 24.
- The 120-node p99 tail at 10/s.

## Limits of this record

- One repetition per 100/s commit and two per 50/s commit; one synthetic origin; shared host.
- The B42/B43 `EXECUTION_CONFLICT` errors in the [PERF-11 record](2026-12-03-perf-11-b42-b43.md)
  were not re-measured and are not attributed here.
