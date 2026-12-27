# RFC IMP-14 · Rehearse contention and backpressure before the throughput baseline

**Measured · P2 · M · Performance and deployment · Figures corrected, HTTP pacing fixed**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PERF-A02](../analysis/performance-and-scalability.md)

## Problem and evidence

The [allocation gate](../../apps/benchmarks/scripts/check_allocation_gate.py) compares allocations and slope on sequential work. Queueing can degrade without moving either counter. [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) already owns the final official throughput campaign.

## Starting point

**First task** — Choose one representative graph and fixed payload. Record actual worker slots, connection pool size, hardware and resource ceilings. Map existing PERF-28 cells before adding any probes.

**Dependencies** — Reuse PERF-28 harness work. [IMP-10](RFC-IMP-10-snapshot-attribution.md) supplies a useful sequential control but does not block setup.

## Proposal

1. Reuse the throughput harness for short exploratory runs at one caller, effective capacity and twice capacity. Compare volatile and PostgreSQL modes. Hold node count, service delays and response size fixed.
2. Add a slow stream consumer and a cancellation during saturation. Measure offered and completed rate, p50/p95/p99, errors, queue age, lock wait and hold, pool wait, CPU, peak heap and time to drain. Count WAL separately from retained rows.
3. Only follow a measured bottleneck into specialized experiments. Separate cold versus reused Wasm instances and narrow versus wide DataFrames from the core graph workload. Exclude unsupported deployment modes from release claims.

## Acceptance and evidence

Report warmup, sample count, duration, raw distributions, missing probes and repeat spread. Verify accepted work reconciles to completions, cancellations and remaining work. Repeat a suspect cell with only the constrained resource varied. State whether waits rise while allocations stay stable. A flat result is valid evidence.

## Compatibility and rollback

Measurement only. Remove probes before the official run. Keep local perf-gates and PERF-28 prerequisites unchanged. Do not publish exploratory numbers as service guarantees.

## Implementation record

Measured on 2026-12-27 at `34b0720`. These are exploratory figures from one shared virtual machine,
not service guarantees. The probes and the harness changes were discarded. No product code,
default or performance gate changed.

### Correction

The figures below were measured with the `alloc-count` benchmark feature. Its counting allocator
updates shared atomics on every allocation and about doubles the CPU time of this graph. The
rejections at 6 and 10 executions/s, the CPU limit and the capacity figures come from that
instrumentation, not from the Host. Do not use them as capacity, and keep `alloc-count` out of the
PERF-28 timing runs. The sections after this one are kept as the record of what was measured.

The volatile cells were repeated at `415c76e` on the same kind of machine, with 10 s of warmup and
60 s of admission. "Succeeded" counts measured executions, and a range covers three runs.

| Build and load | Succeeded |
| --- | --- |
| Without `alloc-count`, 5, 6 and 10/s | All |
| With `alloc-count`, 5 and 6/s | All |
| With `alloc-count`, 10/s | 21 of 522 |

The HTTP pacing still had a defect above that load. The limiter measured each 10 ms from the moment
the previous caller woke, so timer lateness accumulated: the real interval was about 11.2 ms, about
89 starts/s. Above that rate the queue exceeded the 1 s admission wait and most executions failed.
The limiter now measures from the previous start slot. The default interval did not change.

| Executions/s (6 HTTP calls each) | Before | After | Without pacing |
| --- | --- | --- | --- |
| 10 | 600 of 600 | 600 of 600 | 600 of 600 |
| 14 | 535 to 640 of 840 | 840 of 840 | 840 of 840 |
| 16 | 150 to 195 of 960 | 960 of 960 | 960 of 960 |
| 20 | 170 of 1,200 | 516 of 1,199 | 1,200 of 1,200 |

20/s asks for 120 starts/s, above the configured 100, so rejections there are expected. PostgreSQL
mode, the slow consumer and the cancellation cells were not repeated.

### Findings

1. **The HTTP destination spacing rejects work before the Host is full.** With defaults and the
   volatile Host, 5 executions/s all succeed, 114 of 240 fail at 6/s and about 580 of 600 fail at
   10/s with `DEPENDENCY_SATURATED`. The HTTP provider starts at most one call per 10 ms per
   destination and the capability admission waits at most 1 s for one of 64 places.
2. **Removing the spacing turns errors into backlog, because the CPU is then the limit.** All 600
   executions succeed, but p50 rises to about 60 s, peak heap roughly doubles and the process uses
   about four cores for the whole load and drain.
3. **Waits rise while allocations stay stable.** For successful volatile executions allocation is
   108.4 MB at one caller and 108.9 MB at twice the rate with 500 executions in flight. Median queue
   age goes from about 1 ms to 6 s. PostgreSQL mode goes from 226 MB to 231 MB while median queue
   age goes from 23 ms to 5 s.
4. **The stateless Host cannot serve a stream consumer.** `ExecutionHandle::events` fails with code
   `INTERNAL` (`EVENT_STREAM_FAILED`) after the first snapshot, because no execution event store is configured.
   In PostgreSQL mode the slow consumer received its events without stream errors.

Findings 1 and 4 are behavior to decide on, not changes made by this RFC.

### Setup

| Item | Value |
| --- | --- |
| Hardware | Cloud virtual machine, 4 vCPUs (Intel Xeon, 2.10 GHz), 15 GiB, kernel 6.18, cgroup v1 |
| Ceilings | No CPU or memory quota. Host, load generator, HTTP fixture and PostgreSQL share the 4 vCPUs |
| Build | Rust 1.100.1, release profile, features `decision-workflow,postgres-state,sql,alloc-count` |
| Worker slots | 16 effective (64 in one isolation cell) |
| PostgreSQL | 16, local, pool of 32 connections, `max_connections` 100, `shared_buffers` 128 MB, `fsync`, `synchronous_commit` and `full_page_writes` on |
| Graph | [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) F4 shape: 40 nodes, 6 HTTP calls, 10 KiB responses, seed 39 |
| Workload digest | `sha256:87c4d899e4450c23cc2e63fd349f0a32e814174e91404b5790996865d6e2b4b9` |
| Service delay | Seeded, 80, 200 and 300 ms at p50, p95 and p99, served by a child process |
| Provider limits | 64 admitted calls, 1 s admission wait, 16 concurrent calls and 100 starts/s per destination |

**Mapping to PERF-28.** The runs are exploratory versions of cells M1/F4 (volatile) and M7/F4
(PostgreSQL). PERF-28 has no cell for a slow consumer or a cancellation. Its harness does not exist
yet, so these runs extended the [decision benchmark](../../apps/benchmarks/benches/decision_workflow_benchmark.rs)
in a throwaway worktree.

### Method

- Each run used a new process and, for PostgreSQL, a new database. It had 10 s of warmup, drained,
  and then 60 s of admission followed by a drain.
- One caller waits for each result. The other loads are open loop on a fixed schedule, and latency
  is measured from the scheduled time.
- Effective capacity is the highest tried rate without errors or a growing backlog: 5/s volatile and
  2.5/s PostgreSQL. "Twice" is 10/s and 5/s. PostgreSQL completed 3.1 to 3.5/s under that
  overload, so its capacity was chosen conservatively.
- The slow consumer keeps up to 16 event streams open and sleeps 500 ms after each event.
  Cancellation cancels every tenth accepted execution 500 ms after its start.
- Probes recorded wait and hold times of the volatile store mutexes, queue age at dequeue and pool
  acquisition time (including the connection ping). PostgreSQL lock waiters and transaction age
  were sampled from `pg_stat_activity` every 100 ms.

### Results

Median of three runs with minimum and maximum. Goodput is successful executions divided by
admission plus drain time. Latency covers successful executions only, so in rows with many failures
it describes the few that succeeded. CPU is for the Host process, which includes the generator.

| Store / load | Succeeded / accepted | Goodput /s | p50 s | p95 s | p99 s | Drain s | CPU s | Peak heap MB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Volatile / one caller | 233 / 233 | 3.88 [3.80–3.88] | 0.25 | 0.37 | 0.39 | 0.2 | 66 | 319 |
| Volatile / capacity | 300 / 300 | 5.00 [5.00–5.00] | 0.28 | 0.37 | 0.39 | 0.0 | 88 | 321 |
| Volatile / twice | 20 [19–21] / 600 | 0.29 [0.20–0.32] | 5.0 | 24 | 42 | 10 [5–34] | 265 | 280 [266–386] |
| Volatile / twice, slow consumer (one run) | 21 / 600 | 0.25 | 20 | 61 | 74 | 24 | 322 | 356 |
| Volatile / twice, cancellation | 21 [18–22] / 600 | 0.22 [0.20–0.28] | 11 | 62 | 62 | 32 [17–35] | 344 | 433 |
| PostgreSQL / one caller | 135 [125–141] / same | 2.25 [2.08–2.35] | 0.44 | 0.49 | 0.56 | 0.0 | 55 | 25 |
| PostgreSQL / capacity | 150 / 150 | 2.49 [2.49–2.49] | 0.48 | 0.63 | 0.68 | 0.2 | 64 | 30 |
| PostgreSQL / twice | 300 / 300 | 3.29 [3.18–3.36] | 40 | 46 | 46 | 31 [29–34] | 197 | 60 |
| PostgreSQL / twice, slow consumer | 300 / 300 | 3.07 [2.63–3.31] | 46 | 53 | 53 | 38 [31–54] | 220 | 59 |
| PostgreSQL / twice, cancellation | 272 [271–272] / 300 | 2.98 [2.81–3.08] | 38 | 45 | 45 | 31 [28–37] | 191 | 56 |

**Accounting.** In every run, offered equals accepted (no start errors or generator rejections), and
accepted equals succeeded plus failed plus cancelled. Nothing remained after the drain. All volatile
failures were `DEPENDENCY_SATURATED`. PostgreSQL had no failures.

**Cancellation.** Volatile runs cancelled 58 or 59 of 60 requests; the rest had already failed.
Cancel calls took 470 ms at p50. PostgreSQL runs cancelled 28 or 29 of 30, with 75 ms at p50.
Seven cancel calls across both modes returned `EXECUTION_CONFLICT`.

**Stream consumer.** Each PostgreSQL run opened 32 streams and received 1,312 events. Its goodput
range overlaps the run without consumers, so no effect on the producer is shown.

### Waits and storage

| Store / load | Queue age p50 / p99 | Mutex wait / hold, total s | Pool wait p50 / p99 ms | PG lock waiters mean / max | WAL MB | Retained rows |
| --- | --- | --- | --- | --- | ---: | ---: |
| Volatile / one caller | 0.9 / 19 ms | 0.08 / 1.4 | n/a | n/a | n/a | n/a |
| Volatile / capacity | 1.2 / 19 ms | 0.16 / 2.0 | n/a | n/a | n/a | n/a |
| Volatile / twice | 4.8 / 8.1 s | 1.2 / 11 | n/a | n/a | n/a | n/a |
| PostgreSQL / one caller | 21 / 55 ms | n/a | 0.10 / 1.3 | 0.37 / 9 | 135 | 6,075 |
| PostgreSQL / capacity | 23 / 101 ms | n/a | 0.11 / 1.7 | 0.43 / 8 | 153 | 6,750 |
| PostgreSQL / twice | 4.8 / 8.9 s | n/a | 0.33 / 4.7 | 1.33 / 9 | 351 | 13,500 |

PostgreSQL writes about 1.0 to 1.2 MB of WAL and retains 45 rows per execution, 41 of them in
`flektor_execution_events`. The state store mutex is the most held volatile mutex: about 12 s in the
first run at twice the capacity, with about 1 s of total wait.

### Isolation cells

One setting changes against the volatile or PostgreSQL run at twice the capacity. Three runs each.

| Changed setting | Succeeded / accepted | Goodput /s | p50 s | Peak heap MB | Reading |
| --- | --- | --- | ---: | ---: | --- |
| Destination concurrency 16 to 64 | 24 [18–26] / 600 | 0.37 | 5.0 | 274 | Not the constraint |
| Destination spacing 10 ms to none | 600 / 600 | 5.75 [4.23–5.79] | 61 | 618 | Causes the rejections |
| Both of the above | 600 / 600 | 5.85 [4.81–5.96] | 57 | 615 | Same as spacing alone |
| Worker slots 16 to 64 | 14 [13–14] / 600 | 0.17 | 8.3 | 347 | Not the constraint |
| Pool 32 to 8 (PostgreSQL) | 300 / 300 | 3.44 [3.31–3.47] | 34 | 41 | Pool wait rises, goodput does not fall |
| Pool 32 to 64 (PostgreSQL) | 300 / 300 | 3.12 [3.12–3.31] | 44 | 59 | No gain |

The likely reason for finding 1, from reading the provider and not measured: the destination limiter
holds its lock while it sleeps for the spacing and records the start after waking. Timer delays on a
busy CPU would then add up, lowering the real start rate below 100/s while calls keep their admission
place.

### Missing probes and limits

- The admission wait of the capability gate was not recorded. It is inferred from the error code and
  the isolation cells.
- PostgreSQL row and advisory lock wait and hold times were not measured, only sampled waiters. The
  oldest sampled transaction reached 44 to 109 s in four runs and was not attributed.
- Cold against reused Wasm instances and narrow against wide DataFrames were not run. The measured
  bottleneck does not point to either, so no release claim covers them.
- Other deployment modes (TypeScript, child process, remote, workers, several Hosts) were not run.
- Probe overhead is not resolved. Volatile capacity used 88 CPU s with probes and 91 without.
  PostgreSQL used 64 [58–76] with and 80 [68–85] without, and was slower without them (p50 620 ms
  against 483 ms). That direction cannot be a probe cost, so differences of this size between
  PostgreSQL cells are noise.
- `main` advanced during the measurement. The provider and capability admission code did not change
  up to `d63e080`; runtime control and Host shutdown code did and were not measured again.

[IMP-14-measurements.csv](IMP-14-measurements.csv) holds one row per run, including the calibration
runs. [IMP-14-distributions.csv](IMP-14-distributions.csv) holds the raw successful latencies in ms
and the probe histograms as `upper_bound_us:count`, with bucket widths of 12.5 %.
