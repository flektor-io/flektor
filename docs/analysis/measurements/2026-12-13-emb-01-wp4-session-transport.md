# Measurement: EMB-01 WP4 session transport

**Status:** Closes the WP4 measurement. Serving a managed Rust session's Host in memory removes
about 0.27 ms and 29 KB to 35 KB of allocation from each SDK call, compared with the loopback
listeners. Registration is 25% faster and an execution snapshot about 50% faster at p50. A run
(start plus terminal result, two calls) is 1.6% to 2.0% faster, because about 13.5 ms of each run is
spent outside the transport.

## Source and environment

- Source commits: `2c91689eb` for latency and `996dd7447` for allocations (`dirty: true` in both:
  the EMB-01 change and this lane, uncommitted when measured; the second commit changes only an
  RFC)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Machine: a developer laptop running other work at the same time; it was not a quiet machine
- Harness: the `session_transport_calls` lane in `apps/benchmarks/benches/host_public_benchmark.rs`.
  Each transport gets its own stateless `Flektor` session in the same process, the in-memory one
  first. Each iteration times one `register` of a single-node `core.end` workflow, one run
  (`start` and `result`) and one `get` (`ExecutionHandle::snapshot`). Latency runs use 50 warm-up
  iterations and 1,000 measured ones per transport. The `alloc-profile` build installs the dhat
  heap profiler and reports the mean bytes and blocks allocated per call across the process, from
  dhat's running totals; it uses 20 warm-up and 200 measured iterations because dhat slows every
  allocation.

## Commands

```sh
FLEKTOR_BENCH_LANE=session_transport_calls FLEKTOR_BENCH_WARMUP=50 FLEKTOR_BENCH_ITERATIONS=1000 \
  cargo run --release --locked -p flektor-app-benchmarks --bin host_public_benchmark -- \
  --output target/profiling/emb01-latency.json
FLEKTOR_DHAT_OUTPUT=target/profiling/emb01-dhat.json FLEKTOR_BENCH_LANE=session_transport_calls \
  FLEKTOR_BENCH_WARMUP=20 FLEKTOR_BENCH_ITERATIONS=200 \
  cargo run --release --locked -p flektor-app-benchmarks --features alloc-profile \
  --bin host_public_benchmark -- --output target/profiling/emb01-alloc.json
```

## Latency

Two latency runs without a profiler, in microseconds:

| Operation | Transport | Run 1 p50 | Run 1 p95 | Run 1 p99 | Run 2 p50 | Run 2 p95 | Run 2 p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| register | in memory | 755.1 | 885.8 | 960.5 | 764.4 | 905.9 | 989.7 |
| register | loopback | 1,013.1 | 1,217.8 | 1,368.5 | 1,036.4 | 1,185.6 | 1,287.9 |
| run | in memory | 13,555.5 | 14,571.9 | 14,820.0 | 13,682.7 | 14,538.2 | 14,771.2 |
| run | loopback | 13,837.1 | 14,890.6 | 15,135.5 | 13,898.2 | 14,888.8 | 15,169.0 |
| get | in memory | 275.0 | 343.4 | 375.2 | 275.8 | 348.6 | 389.1 |
| get | loopback | 549.5 | 705.6 | 853.3 | 558.9 | 678.9 | 793.7 |

## Allocations

One run under dhat; means per call over 200 calls. Latency under dhat is not comparable and is
not reported.

| Operation | Transport | Bytes per call | Blocks per call |
| --- | --- | ---: | ---: |
| register | in memory | 1,000,297 | 6,257 |
| register | loopback | 1,029,693 | 6,282 |
| run | in memory | 1,875,871 | 7,662 |
| run | loopback | 1,941,228 | 7,787 |
| get | in memory | 245,528 | 1,060 |
| get | loopback | 280,385 | 1,144 |

An earlier pass with a counting global allocator over 1,000 calls per operation agreed within 1%
on bytes: 999,398 and 1,033,222 for `register`, 1,888,218 and 1,955,454 for a run, and 250,831 and
284,702 for `get`.

## Reading

- Each SDK call saves 258 to 283 µs at p50 in memory. A run makes two calls (`StartExecution` and
  `TakeExecutionResult`) and saves 216 to 282 µs. The saving is the two loopback hops: the SDK's
  HTTP request to the control listener, and the gateway's gRPC call to the engine listener.
- The in-memory path saves 29 KB to 35 KB and 25 to 84 blocks per call: 29.4 KB for `register`,
  34.9 KB for `get`, and 65.4 KB with 124 blocks for the two calls of a run. JSON encoding, the gateway's
  protobuf translation, and the gRPC framing stay on both paths, so most of a call's allocations
  remain. Registration alone allocates about 1 MB per call on either transport.
- About 13.5 ms of each single-node run is spent outside the transport, waiting between start and
  the terminal result. That cost is the same on both transports and is not explained by this lane.

## Limits

- One machine, not quiet. Both transports ran in one process, in a fixed order (in memory first),
  so warm-up and order effects are not separated.
- The allocation counts cover the whole process, including Host background tasks that run during
  a call, so block counts vary between passes more than byte counts.
- The run lane uses a stateless session. Durable compositions and larger workflows were not
  measured.
