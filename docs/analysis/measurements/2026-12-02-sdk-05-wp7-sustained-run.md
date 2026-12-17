# SDK-05 WP7 sustained service run (2026-12-02)

## Result

The 30-minute pre-release gate did not pass. The run completed its 1,800-second steady-state
window, but RSS grew through the last half, successful throughput declined, and the load generator
did not sustain its configured offer rate. The zero-decay jemalloc settings did not stabilize
memory in this window; no allocator decay setting was adopted.

The raw JSON report is `/private/tmp/flektor-sdk05-evidence/profiling/sdk05-wp7-1800-decay.json`
with SHA-256
`05c2c0deda5de5205e429eef4738626c946a75c9c1447dc1adfc2905b3326513`. It is diagnostic evidence
from a dirty candidate, not a clean release record.

## Workload and environment

- 120-node B39 decision workflow, 10-KiB response, 25 target offers/s, and 25 clients.
- Linux aarch64 container, 4 vCPUs, 8-GiB cgroup-v2 memory limit; jemalloc with
  `MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0,background_thread:true`.
- The candidate was based on `fcf5f67cae4224d5645c89fbbc9845d00b7a8a9d` with a dirty source tree.
- Workflow digest: `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63`.
- Workload manifest digest: `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.
- Steady-state window: 1,800 seconds; measurement wall time including drain: 1,803.015 seconds.

## Gate evaluation

The sustained checker (`apps/benchmarks/scripts/check-sustained.py`) exited 1 with these results:

| Gate | Observed | Required | Result |
| --- | ---: | ---: | --- |
| RSS range in last half | 51.93% (3,993,800,704–6,067,920,896 bytes) | at most 10% | Fail |
| Successful requests by third | 5,801 / 4,835 / 4,438 | Last/first at least 95% | Fail (76.50%) |
| Offered rate | 19.695/s of 25/s | Generator not rate-limited | Fail |

The run completed 15,100 requests: 15,099 succeeded and one failed with `INTERNAL`. The separate
success counts cover the three steady-state measurement thirds. The checker found 30 RSS samples
in the last half, with no sample gap above its 45-second coverage limit.

## Earlier interrupted attempt

An earlier run targeted 3,600 seconds and was stopped at 2,284.7 seconds after the accepted
threshold changed to 1,800 seconds. Docker exited with status 137 after the requested stop; the
process did not write its final JSON report. Periodic samples reached about 6.24 GiB and appeared
nearly flat after roughly 1,800 seconds. These partial samples do not satisfy the gate and are not
reported as a complete run.

## Follow-up

The memory-growth and throughput behavior remains assigned to PERF-15 WP8. Repeat the service
profile gate from a clean committed source after that work; keep the same RSS, throughput, and
generator validity thresholds. The profile is not release-ready while those gates fail.
