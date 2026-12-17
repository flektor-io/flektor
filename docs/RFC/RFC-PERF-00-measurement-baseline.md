# RFC PERF-00: Measurement baseline and benchmark lanes

**Status:** implemented as of 2026-11-16. WP1-WP4 commits are `2b1bc5fa179279b273b9ebbf5a48b9dedc6af7ff`,
`5bf4be8c870d60fa26ecaec1b6428e6f84ece014`, `f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a`, and
`c87abfb3af936967f1fa5f91bb0b65be8c6c8c09`; WP5 is `e520914c8dd814f7eaca397f7b3b5d7255f9a2ef`.
The Windows campaign records 67 timing rows, nine Postgres records, 23 allocation profiles, a
segmented B12 result for 4,096 mapping nodes, and all four B27 Bun records. Post-DEV-00 Windows
revalidation on 2026-11-16: `./scripts/check.sh` stopped at SDK assembly with D17's redacted
`InvalidInclude`; `./scripts/check.sh api` stopped because `cargo-public-api 0.52.0` is not
installed. Pending Windows validation after the assembly issue is diagnosed:
`cargo run -p flektor-assemble --locked -- --out target/assembled` and `./scripts/check.sh`.
Pending API validation after `cargo install cargo-public-api --version 0.52.0 --locked`:
`./scripts/check.sh api`. Pending validation on CI: B28 after release artifacts are staged with
`python3 scripts/internal/artifact_sizes.py --profile release --artifact-root
target/release-artifacts --extra-root target/size-inputs --check --output-dir target/size-report`.
The CONN-01 B32-B34 lanes also have a clean macOS after-characterization; see the
[HTTP connector measurement session](../analysis/measurements/2026-11-24-conn-01-http.md). It is not a
before/after comparison and does not measure HTTP/2. See the [Windows measurement
session](../analysis/measurements/2026-11-16-perf-00-windows.md).

**D6 notes:** A single 4,096-node B12 chain exceeded this host's memory budget: the earlier release
run reached a 14.96 GiB working set and left 0.33 GiB physical memory available. Following the
owner's direction, B12 was reformulated as 16 independent 256-node chains, covering 4,096 mapping
nodes with a 1.29 GiB peak working set. The composite includes 16 terminal nodes and is not a
single-chain scaling point. B27 ran under Bun 1.4.4. B28 found zero of 100 required release
artifacts because no release artifact set was staged; its report is not a size baseline. The
B21/10,000 DHAT profile also failed to produce output within 25 minutes; allocation data remains
recorded at 1,000 while the timing row at 10,000 is valid.

**Validation:** the benchmark package suite passed with 50 tests, the campaign-metrics-only focused
test passed (1), the activation-cost focused tests passed (2 and 1), and the Postgres measurement
test passed (1; nine records). Default and alloc-profile release builds passed. The measurements
share the clean checkpoint identified in the session. The updated `./scripts/check.sh docs` passed
on Windows from Git Bash with Python 3.12.3: the permanent-documentation language check and all
1,301 local links passed. The one RFC-closing `./scripts/check.sh` attempt
stopped at `flektor-assemble` with the known Windows D17 include-path failure; repeat it after
DEV-00. `./scripts/check.sh api` also remains deferred until after DEV-00.

**Owners:** `apps/benchmarks`, `infrastructure/storage/postgres` tests, `sdk/typescript` scripts,
repository tooling.

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md) (measurement
plan section) and [Distribution footprint review](../analysis/distribution-footprint.md) (measurement plan
section).

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b` (2026-11-14), clean working
tree. File and symbol names in this series were checked against that commit. Recheck them before
editing; line numbers are deliberately omitted because they drift.

**Dependencies:** none. Every other RFC in this series depends on the lane IDs defined here.

## How to use this RFC (read first)

This RFC is written so that a session with no prior context can implement it. It does not change
product behavior. It adds measurement lanes and a recording convention so that RFCs
[PERF-01](RFC-PERF-01-expression-hot-paths.md) through
[PERF-07](RFC-PERF-07-distribution-footprint.md) can prove or reject their changes with numbers.

Before editing, read [AGENTS.md](../../AGENTS.md) (validation commands, import rules, English-only
permanent text), [scripts/README.md](../../scripts/README.md), and
[feature 22](../features/22-observability-and-debugging.md) (existing benchmark documentation).
Check `git status --short` first and preserve existing changes.

## Summary

The analysis documents contain no measurements. They rank code patterns by asymptotic shape and
explicitly refuse to claim speedups. Each optimization RFC needs a before/after comparison that is
reproducible by anyone. This RFC defines:

1. a common benchmark protocol (reusing the repository's existing conventions);
2. a catalog of lanes, each with a stable ID (`B01`...`B38`), the binary that hosts it, its
   workload, its size dimension, and the RFC that consumes it;
3. a result-recording convention under `docs/analysis/measurements/`;
4. the acceptance method every RFC uses (scaling checks and relative thresholds, not absolute
   latency gates).

## Context: the existing benchmark conventions

All facts below were read from the source at the baseline commit.

- Benchmarks are plain binaries, not Criterion. They are declared as `[[bin]]` entries with
  `autobins = false` and `autobenches = false` in
  [`apps/benchmarks/Cargo.toml`](../../apps/benchmarks/Cargo.toml) and live in
  [`apps/benchmarks/benches/`](../../apps/benchmarks/benches).
- A run selects one lane through environment variables:
  `FLEKTOR_BENCH_LANE`, `FLEKTOR_BENCH_SIZE`, `FLEKTOR_BENCH_WARMUP` (default 1) and
  `FLEKTOR_BENCH_ITERATIONS` (default 5, `host_public_benchmark` caps it at 20). The output path is
  the argument after `--output`; the default is `target/profiling/<name>-results.json`.
  `FLEKTOR_BENCH_EVENT_COUNT` (replay) and `FLEKTOR_BENCH_CONCURRENCY` (runtime) are lane-specific.
- A result is JSON with `schemaVersion` 3, `benchmark`, `workloadRevision`, a `digest` of the
  workload, `profile`, `featureSet`, `rustc`, `targetTriple`, `git.commit`, `git.dirty`,
  `platform`, and a `measurements` array. Each measurement carries `p50Nanos`, `p95Nanos`,
  `p99Nanos`, `throughputCallsPerSecond`, `payloadBytes`, `outputBytes`, `warmupIterations`,
  `measuredIterations`, `cacheState` and `counters`.
  [`domain_benchmark.rs`](../../apps/benchmarks/benches/domain_benchmark.rs) is the smallest
  complete example: a `Lane` enum with `ALL`, `from_name`, `name`, `sizes`, `size_unit`; a
  workload struct with `new(lane, size)` and `execute()`; an `expected` value validated before
  and during measurement; a `WORKLOAD_REVISION` constant.
- `FLEKTOR_PROFILE_STEADY_STATE=1` disables the `git` and `rustc` subprocess probes inside
  `command_output`, so they do not run during profiling.
- Allocation profiling uses the `alloc-profile` Cargo feature (optional `dhat = "=0.3.3"`) and the
  helper [`allocation_profile.rs`](../../apps/benchmarks/benches/allocation_profile.rs). It is
  wired into `host_public_benchmark`, `activation_cost_benchmark`, and `replay_benchmark` for B08.
  It requires `FLEKTOR_DHAT_OUTPUT` and installs `dhat::Alloc` as the global allocator.
- Existing lanes: `domain_benchmark` (`subscriptions_register`, `aggregate_count`,
  `aggregate_sum`), `replay_benchmark` (`replay_validate`, `replay_cursor_forward`,
  `replay_serialize`, `state_growth`, `replay_append`, `replay_append_from`, `replay_state_size`),
  `runtime_benchmark` (adaptive concurrency lanes),
  `authoring_benchmark` (including `all_entry_readiness`, `fan_in_compile`,
  `PreconditionValidateDense`), `activation_cost_benchmark` (`chain_execution`,
  `fan_out_execution`, `retry_execution`, `wait_execution`, `activation_breakdown`; requires
  `campaign-metrics`), `idempotency_benchmark`, `host_public_benchmark` (`host_startup`,
  `public_execution`), `stream_runtime_benchmark`, `streaming_benchmark` and
  `wasm_startup_benchmark` (both require `conformance`), `telemetry_span_benchmark`,
  `ipc_benchmark`. Connector-specific lanes also live in `sql_benchmark`, `http_benchmark`, and
  `cache_benchmark`.
- [feature 14](../features/14-scheduling-and-concurrent-execution.md) states that benchmark lanes
  are "a workload definition and algorithmic bound, not a measured latency or capacity claim" and
  that the lane "has no release threshold". This RFC keeps that policy: no lane becomes a CI
  pass/fail gate.
- The source-concentration ratchet
  ([`scripts/config/source-concentration.json`](../../scripts/config/source-concentration.json))
  fails when a production Rust file at or above 2,500 lines grows. `ipc_benchmark.rs` (3,605
  lines) is already listed. Do not add lanes to it; add a new binary instead.
- PostgreSQL behavior is exercised by integration tests under
  [`infrastructure/storage/postgres/tests/`](../../hosting/tests/postgres) using
  `testcontainers_modules` (Docker) and a connection string of the form
  `postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable`. There is no PostgreSQL
  benchmark binary today.
- Tools present on the review machine: `cargo-bloat`. Not present: `cargo-flamegraph`, `samply`,
  `perf`. Do not make any lane depend on them.

## Goals and non-goals

Goals:

- Every change proposed by RFC PERF-01..07 has at least one lane with a recorded "before" result
  taken from an unmodified baseline commit.
- A lane is reproducible: one command, a fixed workload, a digest, a recorded environment.
- Lanes measure the pattern named in the analysis, not an adjacent one.

Non-goals:

- No CI gate and no absolute latency threshold. Hardware varies.
- No new dependency, except as listed in "New binaries" (none are required).
- No change to product behavior, public API, persisted state or contracts.

## Decided design

### D1. Lane protocol

Every new lane follows the `domain_benchmark.rs` pattern:

1. Add the lane to the host binary's `Lane` enum (or equivalent) with a fixed list of sizes.
2. The workload struct builds its input once per process (unless the lane is explicitly about
   cold state) and `execute()` performs exactly the operation under study.
3. `expected` is computed independently of the code under study and compared before warmup and
   on every iteration, so an optimization that changes results fails the lane. Where the result
   is large, compare a SHA-256 digest of the canonical output.
4. The result JSON uses `schemaVersion` 3 and the fields listed above. Add a lane-specific
   `counters` object (for example `{"elements": N, "comparisons": ...}`).
5. Bump the binary's `WORKLOAD_REVISION` string whenever a lane's workload changes. Never edit a
   workload and keep the old revision.
6. Sizes are powers that make scaling visible: use at least three sizes spanning two orders of
   magnitude unless the catalog says otherwise.

### D2. Scaling check (the primary acceptance method)

Absolute times are not comparable across machines; growth is. For every lane with a size
dimension `n`, record `p50Nanos` at sizes `n0 < n1 < n2` and compute the slope
`k = log(t2/t0) / log(n2/n0)` in the same run. Reported verdicts:

- `k < 1.2`: linear or better;
- `1.2 <= k < 1.7`: super-linear (for example `n log n` at small sizes);
- `k >= 1.7`: quadratic-like.

A "before" result that shows the slope claimed by the analysis confirms the finding. An "after"
result must change the slope class, or, for constant-factor RFCs, reduce `p50Nanos` and allocation
counts by the thresholds the owning RFC states. A finding whose "before" slope does not match the
analysis is **rejected** and removed from the implementation scope by an update to the owning
RFC's status section.

### D3. Allocation counts

For every lane that targets allocation or copy volume, extend the binary to start
`AllocationProfiler` under `#[cfg(feature = "alloc-profile")]`, exactly as
`activation_cost_benchmark.rs` does (`mod allocation_profile;` plus `AllocationProfiler::start()?`
at the start of `main`). Run with `--features alloc-profile` and
`FLEKTOR_DHAT_OUTPUT=target/profiling/<lane>-<size>.dhat.json`. Record `total_bytes` and
`total_blocks` from the DHAT output next to the timing result. Timing runs and allocation runs are
separate process invocations; the dhat allocator distorts timing.

### D4. Recording convention

Create `docs/analysis/measurements/` containing:

- `README.md`: the rules in this section;
- one file per measurement session named `YYYY-MM-DD-<rfc-id>-<short-name>.md`.

Every session file has this exact structure:

```markdown
# Measurement: <rfc-id> <lane IDs>

- Commit: <full sha> (dirty: false)
- Toolchain: <rustc -V>, target <triple>, profile release
- Machine: <cpu model, cores, RAM, OS>
- Features: <cargo features>
- Command: <exact command line, including environment variables>
- Phase: before | after

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |

Scaling slope k: <value> (sizes n0..n2)
Verdict: <confirmed | rejected | improved | no change>
Notes: <anything unusual>
```

A "before" and "after" file must share the machine, toolchain, features and workload digest. Raw
JSON results stay out of the repository (`target/profiling/` is ignored); the table is the record.
Do not record `git.dirty: true` runs as evidence.

### D5. Lane catalog

`Host` names the binary. `New` marks a lane that does not exist. Sizes are the values for
`FLEKTOR_BENCH_SIZE` (or the lane's own selector). Existing binaries keep their existing
`required-features`.

| ID | Host binary | Lane name | Sizes | Workload (what `execute()` does) | Consumed by |
| --- | --- | --- | --- | --- | --- |
| B01 | `domain_benchmark` | `aggregate_count` (exists) | 1,000; 10,000 | `$count` over an integer array | PERF-01 |
| B02 | `domain_benchmark` | `aggregate_distinct_unique` (New) | 500; 2,000; 8,000 | `$distinct` over `N` all-different objects `{id: i, tag: "t<i>"}` | PERF-01 |
| B03 | `domain_benchmark` | `aggregate_distinct_duplicates` (New) | 500; 2,000; 8,000 | `$distinct` over `N` objects drawn from 16 distinct values | PERF-01 |
| B04 | `domain_benchmark` | `aggregate_sort_nested` (New) | 1,000; 4,000; 10,000 | `$sort` over `N` objects with 6 nested fields, shuffled with a fixed seed | PERF-01 |
| B05 | `domain_benchmark` | `schema_unique_items` (New) | 200; 800; 3,000 | validate an array of `N` unique objects against a schema with `uniqueItems: true` | PERF-01 |
| B06 | `domain_benchmark` | `schema_pattern_properties` (New) | 16; 64; 256 | validate an object of `N` properties against a schema with 8 `patternProperties` | PERF-01 |
| B07 | `domain_benchmark` | `plan_cache_hit` (New) | 1; 4; 16 (threads) | `ExprPlanCache::get_or_compile` hit loop on one key, `N` threads, fixed total operations | PERF-01 |
| B08 | `replay_benchmark` | `replay_validate` (exists) | event counts 100; 1,000; 10,000 | `ExecutionReplay::validate` | PERF-03 |
| B09 | `replay_benchmark` | `replay_append` (New); `replay_append_from` (PERF-03 after variant) | 50; 200; 800 | build a replay of `N` events using `append`, then the incremental `append_from` path against the same fixture | PERF-03 |
| B10 | `replay_benchmark` | `replay_cursor_forward` (exists) | 100; 1,000; 10,000 | `ReplayCursor::advance` through all events | PERF-03 |
| B11 | `replay_benchmark` | `replay_state_size` (New) | state entries 10; 100; 1,000 at fixed 1,000 events | `validate` while the state map grows | PERF-03 |
| B12 | `activation_cost_benchmark` | `chain_execution` (exists) | existing sizes | per-activation cost, with the allocation profile | PERF-02, PERF-04 |
| B13 | `activation_cost_benchmark` | `timeline_growth` (New) | timeline entries 100; 1,000; 10,000 | one commit-shaped transition (`clone_snapshot`, timeline `push`, `TransitionDelta::from_transition`) over a view that already holds `N` timeline entries | PERF-02 |
| B14 | `activation_cost_benchmark` | `incident_derivation` (New) | 100; 1,000; 10,000 | the incident reconcile step of `commit_mutation` on an incident-free view with `N` timeline entries | PERF-02 |
| B15 | postgres test `postgres_measurements.rs` (New) | `commit_bytes` | transitions 50; 200; 800 | N sequential commits to one execution; report `pg_column_size(view_json)`, total `event_json` bytes, and elapsed time per commit | PERF-02 |
| B16 | postgres test `postgres_measurements.rs` (New) | `visibility_commit` | indexed executions 100; 1,000; 10,000 | commit latency with visibility enabled and one declared attribute | PERF-02 |
| B17 | `activation_cost_benchmark` | `attempt_materialization` (New) | nodes 128; 1,024; 8,192 | `resolve_input_for_attempt` for one node of a `V`-node plan | PERF-04 |
| B18 | `runtime_benchmark` | `broker_select` (New) | workers 1; 16; 256 with task payload 64 KiB | the worker-selection step of `activate_once_with_intent` against in-memory sessions | PERF-04 |
| B19 | `runtime_benchmark` | `metrics_emit` (New) | threads 1; 4; 16 | `Metrics::engine_fencing_rejection` and one static-label counter, recorder installed | PERF-04 |
| B20 | `stream_runtime_benchmark` | `stream_credit` (New) | pending windows 8; 64; 512 | `stream_credits` plus `validate_window_sequence` for one new window | PERF-05 |
| B21 | `runtime_benchmark` | `flow_control_release` (New) | keys 100; 1,000; 10,000 | `release_execution` against the in-memory state store | PERF-05 |
| B22 | `runtime_benchmark` | `entity_inbox` (New) | retained commands 100; 1,000; 10,000 | `claim`, `enqueue` and `stats` after `N` completed commands | PERF-05 |
| B23 | postgres test `postgres_measurements.rs` | `outbox_lease` | batch 1; 64; 1,000 | `lease_pending` on a prepared outbox | PERF-05 |
| B24 | `domain_benchmark` | `plugin_index_validate` (New) | packages 100; 1,000; 8,000 with 2 deps each | `PluginIndex::validate` | PERF-06 |
| B25 | `domain_benchmark` | `decision_table_invoke` (New) | rules 100; 1,000; 10,000 | repeated handler invocation, first rule matches | PERF-06 |
| B26 | `domain_benchmark` | `graphql_size_check` (New) | payload 1 MiB; 8 MiB; 64 MiB | the response size check in the HTTP GraphQL adapter | PERF-06 |
| B27 | `sdk/typescript/scripts/bench-envelope.ts` (New) | `encode_envelope` | payload 64 KiB; 512 KiB; 2 MiB; oversized 16 MiB rejected | `encodeEnvelope` peak heap and time | PERF-06 |
| B28 | `scripts/internal/artifact_sizes.py` (exists) | release sizes | per artifact | raw, gzip, Brotli bytes | PERF-07 |
| B29 | `authoring_benchmark` | `semantic_validate` (New) | nodes 4,096 | full offline structural, catalog, and semantic validation of a valid authoring graph | AUTH-03 |
| B30 | `apps/benchmarks/typescript/host-operator-call.ts` | `graph_host_operator` (New) | one host operator call | compare a Graph node calling a constant-returning TypeScript host operator against `core.mapping` and a `WORKFLOW_CALL` to a Code child in one stateless managed Host | SDK-03 |
| B31 | `sql_benchmark` (New) | `point_query`, `batch`, `transaction`, `result_streaming` | calls/statements/rows 1; 16; 256, each with statement cache off and on | direct SQLx PostgreSQL point queries, batch inserts, multi-statement transactions, and bounded result streaming; reports application request/response round trips and can capture separate DHAT allocation profiles | CONN-04 |
| B32 | `http_benchmark` (New) | `request_round_trip` | request bodies 1 B; 1 KiB; 64 KiB | invoke the HTTP provider through a loopback server and report latency, request/response bytes, allocations, and connection counts | CONN-01 |
| B33 | `http_benchmark` (New) | `large_response_streaming` | response bodies 64 KiB; 1 MiB; 8 MiB | stream HTTP responses from the provider into the artifact store and report latency, allocations, and connection counts | CONN-01 |
| B34 | `http_benchmark` (New) | `pool_reuse` | 1; 8; 64 requests per execution | invoke repeated requests through one provider and pinned client pool; report latency, allocations, requests, and reused connections | CONN-01 |
| B35 | `cache_benchmark` (New) | `get_per_key`, `mget_pipeline` | keys 1; 8; 64 | compare per-key Redis GET round trips with the cache provider's bounded read script pipelined by Redis Cluster slot; report round trips, latency, and digest-verified results | CONN-02 |
| B36 | `cache_benchmark` (New) | `increment` | increments 1; 16; 256 | apply the atomic cache counter Lua script repeatedly to one key; report Redis round trips, latency, and final value | CONN-02 |
| B37 | `cache_benchmark` (New) | `envelope_digest` | bytes 1 KiB; 64 KiB; 1 MiB | SHA-256 digest pre-serialized cache value bytes; report latency and optional DHAT allocations without changing the envelope | CONN-02 |
| B38 | `messaging_benchmark` (New) | `single_publish`, `batch_publish` | messages 1; 16; 64 with 1 KiB payloads | compare confirmed messages through one persistent Kafka producer; report messages/second, logical provider round trips, latency, and separate DHAT allocations | CONN-03 |

Implementation notes for the catalog:

- Lanes B02-B07 and B24-B26 call public SDK items. `domain_benchmark` depends on
  `flektor-sdk` with `default-features = false`; add the SDK features each lane needs to the
  `graph` feature set only if the lane does not compile otherwise, and record the feature set in
  `FLEKTOR_BENCH_FEATURES`.
- B13, B14, B17, B18, B19, B20, B21 and B22 need runtime internals. Existing benchmarks already
  reach internals through the SDK's `internal` namespaces (for example
  `flektor_sdk::core_runtime::internal::{Metrics, adaptive_concurrency, admission}` in
  `runtime_benchmark.rs` and `flektor_sdk::engine_core::internal::FlektorRuntime` in
  `activation_cost_benchmark.rs`). Import from those namespaces. If an item the lane needs is not
  exported there, add the narrowest re-export inside the corresponding `pub mod internal` block
  (`engine/runtime/src/mod.rs`, `engine/application/src/mod.rs`, `engine/ports/src/mod.rs`,
  `engine/domain/src/mod.rs`, `sdk/rust/src/engine_core.rs`) and run `./scripts/check.sh api`.
  Do not widen the documented public API; if the API snapshot changes, state why in the commit.
  Do not use `engine/runtime/src/benchmark_support.rs`: no module declares it, so it is not
  compiled.
- B15, B16 and B23 are `#[ignore]`d integration tests in a new
  `infrastructure/storage/postgres/tests/postgres_measurements.rs`. They use the same
  `testcontainers_modules` setup as `postgres_job_outbox.rs`, print one JSON object per lane to
  stdout, and run with `cargo test -p flektor-infrastructure-storage-postgres --release --test
  postgres_measurements -- --ignored --nocapture`. They require Docker.
- B27 is a Bun script printing JSON. It measures `process.memoryUsage().heapUsed` deltas and wall
  time around `encodeEnvelope` from
  [`sdk/typescript/packages/wasm/src/envelope.ts`](../../sdk/typescript/packages/wasm/src/envelope.ts).
- B35-B37 use the workspace `redis` crate through the optional `cache-benchmark` feature. Set
  `FLEKTOR_CACHE_BENCH_URL` to a dedicated Redis endpoint for B35/B36; the benchmark excludes
  provider serialization and connection startup. B35 measures the Redis command shape used by
  the provider and groups pipelines by slot. B37 hashes already serialized value bytes. Envelope
  digests remain mandatory at every size, so no threshold skips digest validation; the lane records
  its cost without changing the 52-byte v1 header.
- B38 uses the Kafka messaging provider with one persistent producer and a disposable one-partition
  topic. Set `FLEKTOR_MESSAGING_BENCH_BOOTSTRAP` to one loopback IP and port; the local benchmark
  authorizes that exact origin and configures plaintext. Run
  `single_publish` and `batch_publish` at the same size and workload digest. The counter reports
  logical provider calls (N single calls versus one batch call); the provider does not expose wire
  request counts, so wire round trips are unavailable. For allocations, use `alloc-profile` and a
  separate DHAT run.
- B28 reuses the existing tool; this RFC adds only the recording convention.

### D6. Baseline run

The first deliverable of this RFC is a complete "before" measurement of every lane at the baseline
commit, recorded under `docs/analysis/measurements/`. Each optimization RFC starts from those files
and must not begin implementation until its lanes have a "before" file.

## Implementation plan

1. Create `docs/analysis/measurements/README.md` with D4.
2. Add lanes in this order, one commit per host binary: `domain_benchmark` (B02-B07, B24-B26),
   `replay_benchmark` (B09, B11), `activation_cost_benchmark` (B13, B14, B17),
   `runtime_benchmark` (B18, B19, B21, B22), `stream_runtime_benchmark` (B20), the Postgres
   measurement test (B15, B16, B23), the Bun script (B27), and connector-specific binaries as
   their owning RFCs define them. CONN-02 owns B35-B37 in `cache_benchmark`.
3. For each lane, add a unit test in the same file that runs the lane at its smallest size and
   asserts the `expected` result (the existing `aggregate_lanes_return_the_expected_count_and_sum`
   test in `domain_benchmark.rs` is the template).
4. Wire `alloc-profile` into every binary that hosts an allocation-focused lane (D3).
5. Run the baseline (D6) in release mode on one machine, record the sessions, and link them from
   [`docs/analysis/README.md`](../analysis/README.md).

## Validation notes (DEV series)

Benchmark and dhat builds create additional target directories and large profile outputs. Use a dedicated `CARGO_TARGET_DIR` per campaign, record its size after the baseline, and register it as scratch once [DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md) Phase 2 exists. The recording convention in D4 is shared with [DEV-00](RFC-DEV-00-dev-loop-measurement.md); the first of the two to land creates `docs/analysis/measurements/README.md`. Test counts must be non-zero ([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)); `flektor-app-benchmarks` lane tests run under `-p flektor-app-benchmarks`.

## Acceptance criteria

- `cargo test -p flektor-app-benchmarks` passes (the lane unit tests).
- `cargo build -p flektor-app-benchmarks --release --bins` passes for the default feature set, and
  with `--features alloc-profile`.
- Each lane produces its `expected` result and a JSON file, verified by running it once at its
  smallest size. B35-B36 require an available Redis service; B37 runs without external services.
- `docs/analysis/measurements/` holds a "before" session file for every lane in D5 that is not
  waiting on unavailable infrastructure; lanes B15, B16, B23 may be marked "blocked: Docker
  unavailable" with the reason.
- `./scripts/check.sh docs`, `./scripts/check.sh fast flektor-app-benchmarks`, `git diff --check`
  pass. `./scripts/check.sh api` shows no public API change.

## Compatibility and contract impact

None intended. No public API, serialized state, wire contract or digest changes. Any new
re-export in an `internal` namespace must be confirmed against the API snapshots with
`./scripts/check.sh api`.

## Risks

- A lane that exercises the wrong operation can "confirm" a finding falsely. Mitigation: each lane
  entry names the exact function; reviewers check the lane calls it.
- Noise at small sizes. Mitigation: D2 uses sizes spanning two orders of magnitude and
  at least 5 iterations; report p50 and p95.
- Docker-dependent lanes cannot run in every environment. Mitigation: they are `#[ignore]`d and
  recorded as blocked when unavailable; RFCs that depend on them state a fallback.

## Rollback

Delete the new lanes and `docs/analysis/measurements/`. No product code depends on them.

## References

- [`apps/benchmarks/Cargo.toml`](../../apps/benchmarks/Cargo.toml)
- [`apps/benchmarks/benches/domain_benchmark.rs`](../../apps/benchmarks/benches/domain_benchmark.rs)
- [`apps/benchmarks/benches/replay_benchmark.rs`](../../apps/benchmarks/benches/replay_benchmark.rs)
- [`apps/benchmarks/benches/allocation_profile.rs`](../../apps/benchmarks/benches/allocation_profile.rs)
- [`scripts/internal/artifact_sizes.py`](../../scripts/internal/artifact_sizes.py)
- [`scripts/config/source-concentration.json`](../../scripts/config/source-concentration.json)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
