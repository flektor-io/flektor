# Measurement: PERF-19 WP1 Wasm linker construction and WP5 broker selection

**Status:** Diagnostic. Neither measured cost is material, so neither WP changes code. WP1's
instantiation and guest-call split is not measured here (it needs a built guest component); WP5 is
measured end to end for the selection step only.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` plus an unrelated uncommitted hosting
  change that neither measurement exercises
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Host: Apple M5 Pro, no other benchmark running

## WP1: linker construction

A temporary ignored test inside `plugins/host` (`--features wasm`, not committed) timed 5,000
iterations of `Linker::new` followed by `bindings::Extension::add_to_linker::<_, HasSelf<_>>`, after
200 warmup iterations, on an engine with the component model and async support enabled.

| Step | Cost per call |
|---|---:|
| `Linker::new` + `add_to_linker` | 0.9 µs |

Reading: the per-call linker is below 1 µs, so a shared `Linker` or `InstancePre` cannot recover a
material share of a warm execution unless instantiation or type checking is itself large. That split
still needs an identity guest; until then the pooling allocator and `InstancePre` stay unevaluated and
unchanged.

## WP5: B18 `broker_select`

`runtime_benchmark` with `FLEKTOR_BENCH_LANE=broker_select`, 64 KiB task, 20 warmup and 200 measured
iterations per size. The lane covers `BrokerSelectionFixture`, which does not include the transport
or the durable authority.

| Workers | p50 | p95 | p99 |
|---:|---:|---:|---:|
| 1 | 15.5 µs | 18.0 µs | 19.1 µs |
| 16 | 6.2 µs | 6.3 µs | 7.2 µs |
| 256 | 15.4 µs | 16.3 µs | 16.9 µs |

Reading: selection at 256 workers with a 64 KiB task costs about 15 µs, against activations that take
milliseconds. The 1-worker figure is higher than the 16-worker figure, which points to a fixed
cost and run-to-run noise rather than growth in workers; the lane does not split encode and parse
from the stall scan. The cost is not material, so typed tasks and the lazy stall scan are not pursued.

## Limits

- Single process on macOS; no concurrent activations contending for the sessions lock.
- The fixture's sessions are never credit-stalled, so the stall-scan share under stall is unmeasured.
- WP2 (SQL setup) and WP4 (schema fingerprint) are not measured: WP2 needs a secrets backend and a
  database, and WP4 is triggered only by a workload with many distinct schemas.
