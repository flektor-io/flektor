# Measurement: PERF-15 WP8 sustained B39 load

- Commit: `85ee2d86159d2b8de9c5fb386ba0e967762a6f1f` (`git.dirty=true`; candidate qualification, not a before/after comparison)
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, target `aarch64-unknown-linux-gnu`, profile `release`
- Machine: LinuxKit 6.12.76, Debian 12 container, 4 vCPU and 8 GiB cgroup-v2 memory; `jemalloc`
- Features: `decision-workflow,alloc-jemalloc,memory-diagnostics,jemalloc-stats`
- Workload: B39 `decision_load`, 120 nodes, 10-KiB response, 25 clients, 64 HTTP concurrency, no destination RPS spacing, 60-second warmup
- Required gates: RSS range at most 10% over the last half; last-third successes at least 95% of first-third successes; generator not rate-limited; at least 1,800 steady-state seconds

The image was built from the PERF-15 candidate atop the recorded base commit. The JSON records the
dirty state; these results qualify this candidate only and are not a clean before/after comparison.
Raw reports remain under the ignored `target/profiling/perf15-wp8/` directory.

## Attempt 1: 25 requests/s (rejected)

Command parameters: `FLEKTOR_BENCH_RATE=25`, `FLEKTOR_BENCH_SECONDS=1800`,
`FLEKTOR_BENCH_WARMUP=60`, `FLEKTOR_BENCH_CLIENTS=25`.

| Steady seconds | Target/offered requests/s | Offered / admitted / client-rejected | Successes by third | Throughput ratio | RSS range, last half | Generator limited | Errors |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 1,800.0 | 25 / 24.641 | 44,353 / 23,772 / 20,581 | 9,028 / 7,191 / 7,528 | 83.39% | 5.27% | yes | 0 |

RSS plateau passed. Throughput stability and the generator gate failed. The closed-loop pool had
only 25 clients for a 25/s schedule while observed request latency exceeded one second; it rejected
46.4% of scheduled starts before they reached the Host. The measured offer rate also fell below the
benchmark's 99% target threshold. The checker correctly rejects this cell, so it does not close WP8.

The per-structure samples show bounded terminal retention at 256/256, result sessions no higher
than the 25-client pool, no pending or failed cleanup, and execution views/idempotency indexes near
the 256-entry cleanup window. Runtime caches remained at one entry each. The initial and final
event-delivery pending counts were 61,952 and 64,481; RSS stayed within the recorded 5.27% last-half
range. The sustained throughput decline is therefore not attributed to growth in those sampled
per-execution structures. The next cell uses the minimum supported 10/s offer so the 25-client
closed-loop generator can keep up, while retaining the required duration and all three gates.

## Attempt 2: 10 requests/s (gates passed)

The second run used the same container, workload, memory/CPU limits, worker configuration, and
client pool; only the target rate changed to 10/s so the 25-client closed-loop generator could keep
up. It ran for 1,800.0 steady-state seconds after the 60-second warmup.

Command parameters: `FLEKTOR_BENCH_RATE=10`, `FLEKTOR_BENCH_SECONDS=1800`,
`FLEKTOR_BENCH_WARMUP=60`, `FLEKTOR_BENCH_CLIENTS=25`.

| Steady seconds | Target/offered requests/s | Offered / admitted / client-rejected | Successes by third | Throughput ratio | RSS range, last half | Generator limited | Errors |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 1,800.0 | 10 / 9.9994 | 17,999 / 17,999 / 0 | 5,999 / 5,999 / 5,998 | 99.983% | 2.35% | no | 0 |

The raw report has 61 RSS samples and 60 structure samples, each taken about 30 seconds apart.
The final `check-sustained.py` output passes all gates: the last-half RSS range is 27,500,544 bytes
(2.35% of its 1,170,776,064-byte minimum), the last-to-first-third success ratio is 0.99983, the
benchmark offer-clock flag is false, and no scheduled starts were rejected by the client pool.
The 10/s cell completed 17,996 successful executions (9.9983/s over the measured wall window),
with zero errors and 2.39 average cgroup CPU cores used; the cgroup recorded only two throttled
periods.

Per-structure samples stayed bounded: terminal retention remained 256/256; result sessions ranged
from 1 to 4/4,096; execution views and idempotency receipts ranged from 256 to 260; cleanup pending
and failed counts remained zero; and the compiled workflow and redaction caches stayed at one entry
each. Pending event deliveries ranged from 61,952 to 62,694 and ended at 62,387, with the early
increase leveling off. Retained payload accounting ranged from 44,310 to 17,935,545 bytes and did
not trend upward across the run.

Jemalloc allocated bytes rose from 976,541,816 to 999,346,936; active bytes from 1,081,212,928 to
1,115,029,504; resident bytes from 1,149,173,760 to 1,169,096,704; and mapped bytes from
1,152,057,344 to 1,187,119,104. Jemalloc `retainedBytes` rose from 308,609,024 to 564,002,816
(peak 582,615,040) while RSS stayed within the 2.35% range. No `MALLOC_CONF` or decay override was
set, so this is a default-jemalloc observation for PERF-12 WP9; WP8 makes no allocator change.

WP8's 1,800-second candidate qualification passes at the supported 10/s rate. The 25/s attempt
remains recorded as a rejected overload cell. The report records `git.dirty=true`; a clean
committed-source rerun remains pending in CI for the implementation commit.
