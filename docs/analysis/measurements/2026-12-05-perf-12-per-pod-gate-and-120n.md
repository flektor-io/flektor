# Measurement: per-pod gate on the compact cell, 120-node cell, and overload conflicts

**Status:** The compact cell passes every per-pod gate at 50/s over 1,800 seconds. The 120-node
cell remains CPU-bound at about 12.5 successes/s with the same HTTP destination limits. The
`EXECUTION_CONFLICT` errors seen under overload are revision conflicts that exhaust the Host's CAS
retries and reach the client as HTTP 400. No capacity claim is made.

## Source and environment

- Source commit: `e046ce721797157afde5675daed446ba7bd6ab07` (`dirty: false` for the gate and
  120-node cells; `dirty: true` for the diagnostic cell, see below)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-unknown-linux-gnu`;
  features `decision-workflow,alloc-jemalloc`
- Host: Apple M5 Pro running Docker Desktop LinuxKit; Debian 12 container, kernel
  `6.12.76-linuxkit`, Linux aarch64, cgroup v2
- Container limit: 4 vCPU and 8 GiB (`cpu.max` `400000 100000`, `memory.max` `8589934592`)
- Host configuration: effective worker concurrency 16; retained-payload limit 2 GiB; HTTP
  destination `requestsPerSecond` 0 and `maxConcurrent` 64
- Workloads: compact B39, 50 requested nodes (23 generated), digest
  `sha256:30a0c23f85e6b7dd600b6eacc79cb0ae31ec87a3b6f1c46cb1015a182b37557e`; full B39, 120 nodes,
  digest `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63`. Both use
  10,240-byte responses, seed 39, one fault-server origin with p50/p95/p99 latency 80/200/300 ms,
  a 60-second warmup, and clients equal to twice the target rate.

## Command

```sh
FLEKTOR_BENCH_LANE=<decision_load_compact|decision_load> FLEKTOR_BENCH_NODES=<50|120> \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=<rate> FLEKTOR_BENCH_CLIENTS=<2 x rate> \
FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=<1800|600> FLEKTOR_BENCH_VCPUS=4 \
FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 \
FLEKTOR_BENCH_OUTPUT=<report> ./apps/benchmarks/scripts/run-perf10-container.sh
python3 apps/benchmarks/scripts/check-sustained.py <1800-second report>
```

## Per-pod gate: compact cell at 50/s for 1,800 seconds

| Gate | Result | Threshold |
| --- | --- | --- |
| Successes / errors | 90,000 / 0 (offered 49.9999/s, no rejections) | no Host errors |
| Successful overhead p50 / p95 / p99 | 15.4 / 21.3 / 23.5 ms | p99 below 200 ms |
| RSS over the last half | 382.7–407.7 MiB, range 6.51% (30 samples) | at most 10% |
| Successes by third | 29,988 / 30,002 / 29,998 (ratio 1.0003) | at least 0.95 |
| Generator | not rate-limited; client rejection ratio 0 | not limited |

The cgroup used 2,723.2 CPU-seconds (1.51 cores, 0.0303 CPU-s per success including the
generator and the fault server, whose own CPU was 142.6 s), with no throttled periods. Process RSS
was 361.4 MiB at start, 409.6 MiB at peak and 399.8 MiB at stop. Raw JSON SHA-256:
`1068b20b18775d5fa1bdf0dc6556607fd77ba57a39581e5d6e85fddea3bd09cf`.

## 120-node cell with the same destination limits

| Target / actual offers/s | Admitted / client-rejected | Successes / errors | Successes/s | Overhead p50 / p95 / p99 s | Cores | CPU s/success | Throttled periods | RSS start / peak / stop MiB |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- |
| 25 / 24.853 | 7,513 / 7,399 | 7,513 / 0 | 12.480 | 3.52 / 4.44 / 4.87 | 3.80 | 0.3042 | 287 | 1,361.9 / 1,403.2 / 1,380.8 |
| 50 / 46.129 | 7,536 / 20,142 | 7,536 / 0 | 12.463 | 7.61 / 9.66 / 10.06 | 3.85 | 0.3086 | 605 | 1,444.3 / 1,494.9 / 1,454.6 |

Rejections are the closed-loop client pool's: every admitted execution succeeded. The 50/s cell
reports `generatorRateLimited: true`. Raw JSON SHA-256:
`9c9b2304c885e1c330740d0f217f58131d20f0284edf3c9a934870b719d6366e` (25/s) and
`f0e8287efe93cfda72ac108de1f9bc87c479d22c722a43ac8ecc30e5adfa162d` (50/s).

Destination limits do not change this cell: it is CPU-bound, as in the PERF-15 WP2 record
(0.268–0.281 CPU-s per admitted execution at 11.6–13.4 successes/s). Between the compact graph (23
nodes, 0.0271–0.0303 CPU-s per success) and the 120-node graph (0.304–0.309), CPU per success grows
about tenfold for 5.2 times the nodes, `k ≈ 1.4`. The per-activation costs listed in the
[release analysis](../release-performance-bottlenecks.md#where-the-host-spends-work) are the
candidate explanation; this record does not attribute them.

## `EXECUTION_CONFLICT` under overload (diagnostic)

The compact 100/s cell in the [destination-limit record](2026-12-05-perf-12-wp8-http-destination-compact-knee.md)
reported 7 `EXECUTION_CONFLICT` errors. A diagnostic rerun of that cell added an uncommitted
`eprintln!` to `execute_one` in the benchmark, so its report is `dirty: true` and is used only to
identify the error, not for performance figures. It reproduced 11 such errors among 50,416
admitted executions (83.7 successes/s). Every one was an `Err` from `Flektor::run`, not a failed
execution result, with this envelope:

```json
{"scope":"engine","code":"EXECUTION_CONFLICT","category":"conflict","phase":"validation",
 "message":"execution revision conflict","retryable":true,"terminal":false,"pausable":false,
 "contractVersion":"1.0.0"}
```

The transport status was 400. In source:

- `Engine::commit_with_lane` ([commit](../../../engine/runtime/src/engine/commit.rs)) retries a
  revision conflict up to `DEFAULT_CAS_MAX_ATTEMPTS = 8` times with 1–250 ms backoff
  ([config](../../../engine/runtime/src/config.rs)) and then returns `CoreError::ExecutionConflict`.
  The execution lane serializes this process's commits, so the conflicting writer commits outside
  the lane; it was not identified.
- `ControlError::from_core` ([control](../../../hosting/src/transport_impl/engine_service/control.rs)) has no
  arm for `CoreError::ExecutionConflict`, so it falls through to `ControlErrorCode::InvalidArgument`,
  which the REST mapping returns as HTTP 400 with phase `validation`. The envelope still carries the
  retryable `EXECUTION_CONFLICT` code.

The [tenant record record](2026-12-05-perf-12-tenant-record-conflicts-and-120n-gate.md) corrects
this attribution: the exhausted loop is the tenant flow-control record update, not the commit loop.

Two follow-ups remain: identify which control call and which writer produce the exhausted CAS
loop, and decide whether a retryable conflict should map to `ControlErrorCode::Conflict` (HTTP 409)
instead of 400. The second is a transport contract change under feature 24.

## Limits of this record

- One repetition per cell and one synthetic origin; the 120-node cells are 10-minute windows.
- The highest compact rate inside the gate is 50/s; rates between 50/s and 100/s were not
  measured, and no 120-node rate inside the gate was measured with these limits.
- The B41 TypeScript cell was not re-measured.
