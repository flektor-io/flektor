# Measurement: B39 120-node container cell on the December PERF-12 work

**Status:** Clean, interleaved rerun of the 4-vCPU 120-node B39 cell. It compares the 2026-12-05
source with a build that contains PERF-12 WP5 step 1 and WP13 steps 1 and 2. Every admitted
execution succeeded in all four cells. Process RSS is 7–9% lower in both candidate cells. Total
process CPU is 2–4% lower. Successes per second and CPU per success disagree between the two
rounds, so this record claims no throughput change. A first attempt exposed a B39 harness defect,
described below, that discarded its candidate cells. No capacity claim is made.

## Source and environment

- Baseline: `e046ce721797157afde5675daed446ba7bd6ab07`, the source of the
  [2026-12-05 per-pod record](2026-12-05-perf-12-per-pod-gate-and-120n.md).
- Candidate: `d2e644233`, which is `88a75ea9e` (PERF-12 WP13 step 2) plus the B39 harness fix
  described below.
- Both builds are `dirty: false`.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, `aarch64-unknown-linux-gnu`.
  Features `decision-workflow,alloc-jemalloc`.
- Host machine: Apple M5 Pro running Docker Desktop LinuxKit, kernel `6.12.76-linuxkit`.
- Container: Debian 12, cgroup v2, limited to 4 vCPU and 8 GiB.
- Host configuration: worker concurrency 16; HTTP destination `maxConcurrent` 64 and
  `requestsPerSecond` 0.
- Workload: full B39 with 120 nodes, digest
  `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63`.
  - 10,240-byte responses, seed 39.
  - One fault-server origin with p50/p95/p99 latency of 80/200/300 ms.
  - Target 25/s from 50 clients, with a 60-second warmup and 600 seconds measured.
- Cells ran interleaved in two rounds, baseline before candidate in each round.

## Command

```sh
FLEKTOR_BENCH_LANE=decision_load FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=50 FLEKTOR_BENCH_WARMUP=60 FLEKTOR_BENCH_SECONDS=600 \
FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 \
FLEKTOR_BENCH_OUTPUT=<report> ./apps/benchmarks/scripts/run-perf10-container.sh
```

## Results

| Cell | Offered/s | Admitted / client-rejected | Errors | Successes/s | Overhead p50 / p95 / p99 s | CPU s | CPU s/success | Throttled periods | RSS start / peak / stop MiB |
| --- | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| Baseline, round 1 | 24.890 | 8,218 / 6,716 | 0 | 13.696 | 3.22 / 3.69 / 4.14 | 2,261 | 0.2751 | 603 | 1,349 / 1,416 / 1,399 |
| Candidate, round 1 | 24.880 | 9,382 / 5,546 | 0 | 15.637 | 2.76 / 3.34 / 3.88 | 2,215 | 0.2361 | 477 | 1,230 / 1,291 / 1,276 |
| Baseline, round 2 | 24.909 | 8,180 / 6,766 | 0 | 13.633 | 3.22 / 3.80 / 4.46 | 2,264 | 0.2767 | 711 | 1,349 / 1,417 / 1,377 |
| Candidate, round 2 | 24.524 | 7,588 / 7,127 | 0 | 12.646 | 3.08 / 5.88 / 7.30 | 2,178 | 0.2871 | 497 | 1,242 / 1,295 / 1,266 |

CPU is the benchmark process's CPU time and includes the closed-loop client. Rejections come from
the client pool, as in the 2026-12-05 record. The two baseline cells agree within 0.5%.

The candidate cells disagree:

- Round 1 shows 14% more successes per second and 14% less CPU per success than its baseline.
- Round 2 shows 7% fewer successes per second, 4% more CPU per success, and a p99 overhead of
  7.30 s.
- The round-2 candidate also reports `generatorRateLimited: true` and an offered rate of 24.52/s
  against about 24.9/s in the other three cells. This points to contention on the Docker host
  during that cell, but the record does not prove it.

What holds in both rounds:

- Peak RSS is 125 and 122 MiB lower, about 8.8% and 8.6%.
- Total process CPU is 2.0% and 3.8% lower.
- Throttled periods are lower, 477 against 603 and 497 against 711.

The PERF-12 records measured store-stage reductions in the `decision_stages` lane. This end-to-end
cell does not resolve them into a throughput change beyond noise. The cell remains CPU-bound at
12.6–15.6 successes/s. The 2026-12-05 record ran the same cell at 12.5/s. Its 0.304 CPU-s per
success is cgroup CPU, which includes the fault server, so it is not directly comparable with the
process CPU above.

Raw JSON SHA-256, in table order:

- `0bb4a54f3597d4504dce215e04ddd89e8b716c33f74e88ff9913b61a91a9f2d9`
- `12f25319b7dfb286bf828ee076bed8287bcbd5f29883c3321c3449779211559b`
- `fe16b370a6b798d6e31b7caf9eb4d5de4f1f1496611b64a1ded6a8807e9946a9`
- `9a3d40dfc18040ebf75be13f0cc74d798ce26cfd776be1ab17439658ff6d5edf`

## Harness defect found by the first attempt

The first attempt measured `88a75ea9e` directly. Its candidate cells completed 3,719 and 3,693
executions, of which 3,704 and 3,680 failed with `DEPENDENCY_SATURATED` at the first HTTP node.
Their raw JSON SHA-256 values are `8ef9ea29e5c24ff36532c0460fde01cded0fb1ed26ba825b3cb85cab7dcf652f`
and `50022c6b8dea55aa1902640fe67d99736b1cdac7ea0a29fe8209e721218d407d`. The baseline cells of that
attempt had no errors.

How the failure arose:

- Since ARCH-01, the Host no longer builds the first-party HTTP provider from a connector profile.
- B39 registers the provider itself through `HostComposition::register_connector_provider`.
- B39 still wrote its destination limits into the profile's `flektor-http` provider settings,
  which nothing reads any more.
- The registered provider therefore kept its defaults: 16 concurrent requests and 100 request
  starts per second per origin.
- With one fault-server origin, calls queued behind those limits for longer than the 1-second
  dependency acquire timeout of the capability registry.

Commit `d2e644233` applies the limits to the provider that B39 registers. A product follow-up
remains open: a connector profile's `providerSettings` are ignored silently when the provider is
registered through `register_connector_provider`, so other Host compositions can lose configured
limits the same way.
