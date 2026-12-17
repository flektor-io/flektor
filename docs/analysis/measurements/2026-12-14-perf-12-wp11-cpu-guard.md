# PERF-12 WP11 aarch64 CPU guard reference

Date: 2026-12-14. This is a single qualified diagnostic run of the optional PERF-12 B39 CPU
regression guard. It validates the guard against its reference cell; it is not a before-and-after
comparison, an isolated Host CPU measurement, or a capacity claim.

## Reproduction identity

| Field | Value |
| --- | --- |
| Source commit | `9eb4782a594b5719e62b62b50e62ac18d05e0da0` (dirty working tree) |
| Container image | `sha256:5f3f236b813eed5ae4ea6c1f7b9fb2c2332bfe66d792232ec6e61dcf005817f9` |
| Workload digest | `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557` |
| Graph digest | `sha256:bf04e37cd429fe40906dc9c50198667b75a9b8ffc7dddfe4342c432cb7b65b63` |
| Raw report SHA-256 | `8f14346730711f9928f71bc82c6b7ef82776dea9dde55e271060802952904ea5` |
| Build | Linux aarch64, release, `decision-workflow,alloc-jemalloc` |
| Runtime | Docker Desktop LinuxKit, cgroup v2, 4 vCPU, 8 GiB |
| Workload | B39 `decision_load`, 120 nodes, 10-KiB response, 10/s, 20 clients, 2 client threads |
| HTTP destination | 64 maximum concurrent requests, no request-start spacing |
| Window | 30-second warmup, 180-second steady state |

The container was built from a dirty checkout based on the source commit above. The raw report is
under the ignored `target/profiling/` directory and is not committed; its SHA-256 is recorded for
local verification. The image and report were produced by
`FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=10 FLEKTOR_BENCH_CLIENTS=20 FLEKTOR_BENCH_CLIENT_THREADS=2 FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 FLEKTOR_BENCH_WARMUP=30 FLEKTOR_BENCH_SECONDS=180 FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc FLEKTOR_BENCH_OUTPUT=target/profiling/perf12-wp11-cpu-guard-reference-qualified.json FLEKTOR_BENCH_PERF12_CPU_GUARD=1 ./apps/benchmarks/scripts/run-perf10-container.sh`.

## Result

| Metric | Result |
| --- | ---: |
| Offered rate | 9.9999/s |
| Completed successes | 1,800 |
| Host errors / client rejections | 0 / 0 |
| Successes in the three measurement thirds | 598 / 600 / 600 |
| Throughput | 9.9887/s |
| Successful engine-overhead p99 | 70.30 ms |
| Successful end-to-end p99 | 349.24 ms |
| Parent-process CPU | 328.970 s |
| Dedicated `bench-client` thread CPU | 15.940 s |
| Client-adjusted Host-runtime upper bound | 313.030 / 1,800 = 0.17391 CPU-s/success |
| Reference baseline / 20% guard limit | 0.1958 / 0.23496 CPU-s/success |
| Cgroup CPU throttling | 0 periods, 0 usec |

The guard passed. It subtracts the named client threads from parent-process CPU; the remaining
value still includes the in-process Worker and loopback transport. The fixture ran in a child
process and used 3.020 CPU seconds, separately from the parent. Cgroup CPU includes both processes.

This one run validates only the optional aarch64 reference-cell guard. Its source was dirty, and
there is no exact-SHA CI result, cross-architecture baseline, paired candidate comparison, or
isolated Host CPU measurement. PERF-12's slope, sustained-rate, and adoption gates remain unmet.
