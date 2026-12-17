# Measurement: PERF-12 WP10 terminal wakeup count and WP11 sizing bound

**Status:** source recheck and sizing interpretation, 2026-12-14. The normal in-memory terminal
signal path has at most one monitor wakeup per execution. The recorded WP11 process split supports a
per-pod sizing bound, not an isolated Host CPU measurement or a capacity claim.

## WP10: terminal monitor wakeups

`process_delivery` invokes the terminal callback only after acknowledging a newly terminal
execution. `TerminalNotifications::notify` removes the sender for that execution before publishing
the watch change, so a subscription can receive at most one notification. A monitor first checks
status, then waits for that notification, then checks the terminal status and loads the full view
once. If the execution becomes terminal before the monitor subscribes, the first status check sees
the terminal state and it does not wait. These paths bound the normal signal-backed monitor to one
wakeup; failed store reads and durable-store polling still use their documented retry or polling
paths. The focused Host test verifies matching-execution delivery and one-shot notification.

## WP11: CPU bound and pod sizing

The 2026-12-06 [WP11 split](2026-12-06-perf-12-wp11-host-cpu-split.md) used one run per cell on
Docker Desktop LinuxKit with a 4-vCPU, 8-GiB cgroup. Removing the dedicated `bench-client` thread
CPU from the parent process gives an upper bound for Host runtime work; it still includes the
in-process Worker and loopback transport. The fixture is a separate child process and is reported
separately.

| Cell | Parent process CPU per success | `bench-client` CPU | Fixture CPU | Host runtime upper bound |
|---|---:|---:|---:|---:|
| 120 nodes, 10/s | 0.1970 CPU-s | 0.0012 CPU-s | 0.0016 CPU-s | 0.1958 CPU-s |
| Compact, 23 generated nodes, 25/s | 0.0250 CPU-s | 0.0003 CPU-s | 0.0006 CPU-s | 0.0247 CPU-s |

For a 50/s peak and a 4-vCPU pod at 70% target utilization, the CPU term is
`ceil(peak × CPU-s per success / (4 × 0.7))`: four pods for the 120-node bound and one for the
compact bound. The rate term is `ceil(peak / R)`. The compact cell has a clean 30-minute gate at
50/s, so the combined bound is one pod for that workload. The 120-node cell has only run at 10/s
for its 30-minute memory gate; using `R = 10/s` makes the combined bound five pods. This arithmetic
does not establish throughput at 50/s for the 120-node workload.

The benchmark does not isolate Host CPU from the in-process Worker and loopback transport and ran
once per cell. The optional [B39 CPU guard](../../../apps/benchmarks/scripts/check_perf12_cpu_guard.py)
compares this client-adjusted upper bound with a 20% allowance on the same aarch64 reference cell;
its scheduled exact-SHA CI invocation remains pending. This guard does not generalize across
architectures. No adoption-capacity or SLA claim follows from this sizing bound.
