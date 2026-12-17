# Measurement: PERF-15 WP2 worker permit release on the B39 120-node cell

- Commits: WP2 `97aa07adb3c74ded6642163477a08ed348354919`; controls `84f9351ebbd79edca79c3f68e28021a9433fc230`,
  `da9893ce6cd4a00e1192a376c31ba3eaa8df092d`, and `5084676f` (pre-WP2); dirty: false for all runs, built
  from clean worktrees
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro; Docker Desktop LinuxKit Debian 12 container, kernel `6.12.76-linuxkit`,
  4 vCPU / 8 GiB cgroup v2
- Features: `decision-workflow,alloc-jemalloc`; the stage run adds `stage-metrics`
- Phase: before and after; single runs

All runs use 120 nodes, 10-KiB responses, the default 80/200/300-ms external latency, 25 offers/s,
25 clients, and `flektor-http` destination limits of 64 concurrent with `requestsPerSecond: 0`.
WP2 runs keep the default worker settings: 16 workers and, derived, 128 in-flight activations.
Workload digest: `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Results, 60-second warmup and 600-second window

| Run | Success/s | Successes | `ADAPTER_FAILED` (share) | p50 s | p99 s | p99 overhead s | Cores | CPU s per admitted | RSS start → peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before WP2, 16 workers | 6.437 | 3,880 | 212 (5.2%) | 3.54 | 4.39 | 4.12 | 1.77 | 0.260 | 1,223 → 2,549 |
| Before WP2, 64 workers | 11.535 | 6,932 | 248 (3.5%) | 1.93 | 2.97 | 2.75 | 3.28 | 0.274 | 1,472 → 3,750 |
| WP2, 16 workers | 11.952 | 7,191 | 908 (11.2%) | 1.79 | 2.91 | 2.68 | 3.22 | 0.238 | 1,473 → 3,897 |

Warmup failure shares: 0.6% before WP2 with 64 workers, 3.7% with WP2.

## Stage timers, 30-second warmup and 180-second window

Per activation, from `stagesPerExecution` divided by claims:

| Timer | Before WP2, 16 workers | Before WP2, 64 workers | WP2, 16 workers |
| --- | ---: | ---: | ---: |
| Success/s | 6.591 | 13.537 | 14.760 |
| Queue wait | 468.1 ms | 83.5 ms | 85.8 ms |
| Job handling | 19.4 ms | 32.1 ms | 24.2 ms |
| Persist | 4.0 ms | 12.8 ms | 5.6 ms |
| Lane wait | 2.7 ms | 11.4 ms | 4.5 ms |
| Cores used | 1.80 | 3.64 | 3.60 |
| `ADAPTER_FAILED` share | 3.6% | 2.8% | 6.7% |

## Interpretation

- With the default 16 workers, WP2 reaches the throughput and tail latency that previously needed
  64 workers: 11.952 successes/s against 6.437/s before WP2 (+86%), p99 2.91 s against 4.39 s, and
  queue wait per activation 86 ms against 468 ms. CPU per admitted execution is 8–13% lower than
  either control, and persist and lane waits stay near the 16-worker values because only 16
  activations run on the executor at a time.
- RSS grows through the window by a similar amount in the 64-worker control and the WP2 run, so the
  growth follows the number of executions completed, not WP2.
- **Regression:** `ADAPTER_FAILED` rises to 11.2% of admitted executions with WP2, against 3.5% for
  the 64-worker control at the same throughput, and the share grows over the run (3.7% in warmup,
  6.7% in the 180-second run). The reports do not record failure messages, so the cause is not
  attributed. Candidates are more concurrent external calls than before (up to 128 suspended
  activations against 64 workers), HTTP or node timeouts while a resumed activation waits for a
  permit, and the in-container fault server under that concurrency. The attribution below rules
  these out.

## Attribution of the `ADAPTER_FAILED` regression

Temporary probes (local patches in throwaway worktrees, not committed; reports carry `dirty: true`)
logged every failed start and timed each stateless terminal cleanup. 30-second warmup and
180-second window:

| Run | Success/s | Failed starts (share) | Cleanups timed | Mean cleanup | Max cleanup | Cleanup retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| WP2, 16 workers, 128 in flight | 13.901 | 188 (7.0%) | 2,750 | 7.5 ms | 58.3 ms | 0 |
| WP2, 16 workers, 64 in flight | 14.363 | 140 (5.1%) | — | — | — | — |
| Before WP2, 64 workers | 13.942 | 69 (2.7%) | 2,750 | 6.9 ms | 46.7 ms | 0 |

- Every logged failure is the same rejected start, returned by `host.run` within 0.4–108 ms:
  `stateless execution cleanup is pending; new starts are temporarily unavailable`
  (`hosting/src/embedded_host/control/execution.rs`, retryable, `Unavailable`, reported as
  `ADAPTER_FAILED`). No HTTP request, node, or activation failed: the fault server always answers
  200.
- An in-memory embedded Host rejects every new start while any terminal execution's purge is
  pending. The terminal monitor adds the execution to the pending set before it delivers the result
  and removes it when the purge ends (`hosting/src/embedded_host/terminal_monitor.rs`), so with about
  14 completions per second the gate is closed roughly 10% of the time.
- WP2 does not lengthen cleanups or cause retries: mean and maximum purge times are within 10–25% of
  the control, with no retries in either run. The higher rejection share comes from when starts
  arrive relative to the purge windows; capping in-flight activations at 64 lowers it from 7.0% to
  5.1%. The timing mechanism is not isolated further.
- The regression is therefore in the global start gate, not in WP2's execution path. Executions
  that start still complete, and the rejected starts are retryable, but the B39 harness counts them
  as failures and does not retry.

## After the cleanup start gate fix

`35312c9f`, `fc948adc`, `4fb886bb`, and `5e81c835` change the gate so an in-memory embedded Host blocks starts only
while a terminal cleanup has failed, and otherwise rejects only a start that reuses the execution id or the idempotency
key of an execution whose purge is pending. At the time of these measurements, keyless starts remained blocked by any
pending purge; PERF-15 WP7 later added a runtime-backed preview of their derived ids so only a matching keyless start is
held. The Rust SDK sends a fresh idempotency key and execution id per start, so its starts no longer wait for unrelated
purges. `4fb886bb` alone had no effect (11.96% rejected) because it still blocked every start that carried an idempotency
key.

| Run, commit `5e81c835` | Success/s | Successes | Failed starts | p50 s | p99 s | p99 overhead s | Cores | CPU s per admitted | RSS start → peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 600-second window | 11.578 | 6,957 | 0 | 1.90 | 3.32 | 3.07 | 3.25 | 0.281 | 1,454 → 3,717 |
| 180-second stage run | 13.449 | 2,443 | 0 | 1.68 | 2.71 | 2.48 | 3.64 | 0.268 | 1,268 → 2,066 |

- Every admitted execution now succeeds, in the warmup and in both windows, against 248 failed starts (3.5%) for
  the pre-WP2 64-worker control and 908 (11.2%) for WP2 before the gate fix.
- Success throughput is within 3–4% of the WP2 run before the fix and of the 64-worker control, with the container at
  3.25–3.64 of 4 cores, so CPU is the bound. CPU per admitted execution rises to 0.27–0.28 s because rejected starts,
  which cost almost nothing, no longer count as admitted executions.
- p99 end-to-end latency rises from 2.91 s to 3.32 s in the 600-second window: every admitted execution now runs, so
  more executions are in flight at the same CPU.

Raw files: `target/profiling/perf15-gate3-b39-120n-10k-25s.json`, `target/profiling/perf15-gate3-stages-120n.json`,
`target/profiling/perf15-gate-*.json` (the `4fb886bb` runs),
`target/profiling/perf15-wp2-b39-120n-10k-25s.json`,
`target/profiling/perf15-wp2-stages-120n.json`,
`target/profiling/perf15-wp2-control-pre-w64-b39-120n-10k-25s.json`,
`target/profiling/perf12-wp8-http-rps0-c64-b39-120n-10k-25s.json`,
`target/profiling/perf12-wp8-queue-rps0-w{16,64}-120n.json`, and the probe reports
`target/profiling/perf15-wp2-probe*.json`.

Verdict: improved. With 16 workers, WP2 matches a 64-worker Host; the rejected starts came from the global
stateless cleanup start gate, and after its fix no admitted execution fails.
