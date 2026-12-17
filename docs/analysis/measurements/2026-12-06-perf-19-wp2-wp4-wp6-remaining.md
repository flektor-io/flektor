# Measurement: PERF-19 WP2 SQL setup, WP4 schema cache, and remaining WP6 lookups

**Status:** Diagnostic microbenchmarks. None of the measured costs is material, so none of these
items changes code. WP2 measured only the CPU part of per-query setup; the secret backend is not
included.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` plus an unrelated uncommitted hosting
  change that no probe exercises
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Host: Apple M5 Pro, one thread. Each probe was a temporary example or standalone file that was not
  committed.

## Results

| Item | What ran | Cost |
|---|---|---:|
| WP2 SQL setup (CPU part) | `PgConnectOptions::from_str` on a 150-byte DSN with five parameters, real sqlx | 3.82 µs |
| WP4 warm validation | `SchemaSource::validate` through `CompiledSchemaCache`, small object schema, 1, 16, and 128 distinct schemas | 0.91, 0.81, 0.80 µs |
| WP6 plan cache hit | `ExprPlanCache::get_or_compile` on a hit, 512 slots, real crate | 52.9 ns |
| WP6 plan compile | `ExprPlan::compile` on a three-field expression, includes building the JSON value | 656 ns |
| WP6 HTTP labels | `format!("{}xx")` plus one owned binding label, standalone replica | 38.0 ns |

## Reading

- **WP2.** The DSN parse is 3.8 µs, and the SHA-256 of 150 bytes is a fraction of that. Against a
  database round trip of milliseconds, the CPU setup is not material. The remote secret backend path
  (port latency per resolve) is not measured, so the WP2 condition for caching, a rotation signal from
  the secrets port, stays unevaluated and no cache is added.
- **WP4.** Warm validation, which includes fingerprinting, the mutex, and the scan, stays under 1 µs
  even with 128 distinct schemas, so no map keyed by fingerprint is justified.
- **WP6.** A plan cache hit costs 53 ns including the two key allocations; a borrowed key could save
  only part of that. Compiling outside the mutex matters only on misses, which are not the steady
  state. HTTP label construction costs 38 ns per request against tens of milliseconds of HTTP.

## Limits

- Single thread: the plan cache mutex and the validation cache mutex are not contended.
- WP4 used one small schema shape; larger schemas raise fingerprint time in proportion to their size.
- The HTTP label figure is a replica of the construction, not the provider.
