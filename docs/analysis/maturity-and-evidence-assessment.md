# Maturity and evidence assessment

Reviewed on 2026-11-17 against commit `7fb8868e`. This is a scoped source check of selected claims
about the repository's size, design, safety discipline, and limits. It compares what the code and
guides state with what the repository measures. No benchmark was run and nothing was compiled.

## Summary

Flektor's design and engineering process are well evidenced in source. Its measured behavior is
not. The repository declares in
[the limitations guide](../features/28-limitations-and-absent-capabilities.md) that 1.0 has no
published throughput, latency, or deployment-capacity guarantee and that benchmarks have no release
thresholds. Any statement about performance, footprint, or distributed readiness is therefore a
design claim until a measurement backs it.

The gap is between intent and result, not between claim and code. The guides are consistently more
conservative than informal summaries of the project, and a summary should inherit that restraint.

## What the source confirms

| Area | Evidence |
| --- | --- |
| Scale | 1,355 tracked Rust files and about 656,000 lines (`git ls-files '*.rs'`). |
| Connector set | 15 directories under `connectors/`, one of which (`data-plane`) is shared infrastructure rather than a connector. |
| Measurement tooling | 13 benchmark files in `apps/benchmarks/benches/` and 8 fuzz targets in `fuzz/fuzz_targets`. |
| Lock sharding | `COORDINATION_SHARDS = 32` in `engine/runtime/src/engine/sharded_map.rs`. |
| Readiness set | `ReadyNodeSet` in `engine/application/src/plan/types.rs`; the `O(R + W + E)` bound is documented in [feature 14](../features/14-scheduling-and-concurrent-execution.md). |
| Unsafe policy | `unsafe_code = "deny"` in the workspace lints. Real `unsafe` appears only in `apps/loopback/src/ffi.rs`, `plugins/sandbox-linux/src/lib.rs`, and the Wasm guest fixture, matching the [agent guide](../../AGENTS.md). `apps/loopback/src/lib.rs` also matched an unsafe pattern and was not inspected. |
| Automated guards | `scripts/internal/check_architecture.py` (1,824 lines), `scripts/config/sleep-allowlist.json`, and an `expect`/`unwrap` inventory. |
| Concurrency models | `apps/tests/runtime-loom-tests` models membership renewal, lease expiry, and commit fencing. |
| Documented limits | 50,000 timeline entries per execution, PostgreSQL as the only durable database, and no per-tenant quotas, as stated in feature 28. |
| Build profiles | `release` (`opt-level = 3`, thin LTO) and `release-size` (`opt-level = "z"`, `panic = "abort"`) in `Cargo.toml`. |

## Where claims outrun the evidence

1. **Performance.** No throughput or latency figure is published and no benchmark has a release
   threshold. The runtime crate references `Arc` about 1,000 times, so allocation-free operation
   should not be assumed. Sharding and the readiness bound are sound designs, not measured results.
   See [algorithmic performance](algorithmic-performance.md) and
   [memory usage](memory-usage-review.md).
2. **Loom is not formal verification.** Loom explores thread interleavings of small models that live
   in a test crate. It does not verify the production runtime. See
   [concurrency and unsafe review](concurrency-and-unsafe-review.md).
3. **`unwrap` and `expect` allowances.** The workspace sets both lints to `warn`, and the committed
   inventory records 342 calls (330 `expect`, 12 `unwrap`) in 222 functions. About half sit in
   benchmarks, playground scenarios, and test support. The rest are mostly invariant checks on
   static data, such as connector `descriptor` constructors and digest or canonical-bytes helpers,
   with a few in runtime paths such as `wiring.rs` and `flow_control.rs`. The guard requires an exact
   match per function, so any change, including a reduction, needs a reviewed inventory edit. The
   2026-11-18 source recheck found seven per-function inventory drifts (three production entries and
   four test helpers); ARCH-00 records them and classifies the live runtime sites without converting
   an invariant check into a typed error.
4. **Large files.** `scripts/config/source-concentration.json` records 29 current production files
   at or above the 2,500-line threshold, with exact line counts and dated review dispositions. The
   largest is `hosting/src/ingress_http.rs` at 3,957 lines. ARCH-00 reconciled moved paths and current
   counts on 2026-12-11; it records keep rationales and candidate seams without mechanical splits.
5. **Size budgets are ceilings.** The bridge artifacts have hard limits of 128 MiB stripped and
   64 MiB gzip in `scripts/config/size-budgets.json`. Measuring far below such a ceiling does not
   show the artifact is small. See [distribution footprint](distribution-footprint.md).
6. **Embedded creation is not process isolation.** `Flektor::create` starts a local Host reached
   through an authenticated loopback protocol and shares the consumer process with the native
   bridge. Feature 28 states it does not isolate panics or memory-safety faults and implies no
   performance advantage. See [embedded mode isolation](embedded-mode-isolation.md).
7. **Unsupported or internal surfaces.** For 1.0, feature 28 lists the Wasm component runner and
   WIT, Console, MCP, and SQL introspection as unsupported. Redis, Kafka, objects-S3, Vault, and
   business audit are internal options, not announced integrations. They should not be counted as
   capabilities.
8. **Sandboxing is Linux-only.** Production enforcement uses cgroups v2 and Landlock. macOS and
   Windows make no sandbox claim, and Landlock port rules are not a network namespace
   ([security guide](../features/23-security.md)). See [security review](security-review.md).
9. **Distributed readiness.** Feature 28 states the local slice does not demonstrate a complete
   distributed deployment or a full port matrix with concrete providers. A multi-host harness
   already exists in `apps/tests/cluster-tests`: 23 tests that kill and restart Hosts, restart
   PostgreSQL, Kafka, and Redis, and skew a clock against a membership lease. Three of them are
   `#[ignore]` capacity and soak campaigns that need manual configuration. What is missing is a
   recorded result, not the harness.

## Recommended improvements

Ordered by how much each closes the gap between design and evidence.

1. **Publish benchmark results without gating on them.** Keep the existing policy of relative
   thresholds and no absolute CI gate, because hardware varies. Record each lane's result with
   hardware and date in [performance measurement records](measurements/README.md) so a reader can
   see measured behavior.
2. **Review the runtime-path `unwrap`/`expect` allowances.** Decide per entry whether a typed error
   is better than the invariant check, and leave the static-data ones alone.
3. **Give concentrated files a plan.** Add a split plan or a review date to each entry in
   `source-concentration.json`.
4. **Tighten size budgets.** Replace ceilings far above current size with measured baselines and the
   existing tolerance ratio.
5. **Record cluster evidence.** Run the existing cluster harness, including the ignored campaigns,
   and record the results so feature 28 can state what is demonstrated.
6. **Add the smallest per-tenant controls.** See [multi-tenancy requirements](multi-tenancy-requirements.md).
   Until then, document the one-Host-per-tenant operating cost.
7. **Keep the sandbox boundary visible.** State the Linux-only enforcement wherever security
   posture is described.

## How to describe the project

Separate each statement into one of three kinds:

- **Measured:** a command, its output, hardware, and a commit.
- **Documented:** stated in a guide with source evidence.
- **Judgment:** an opinion, labeled as one.

Count lines and files from `git ls-files`, not the working directory, because generated and build
output inflate the latter. Present numeric scores only when each is tied to a metric that can be
recomputed. Include the "unsupported in 1.0" list from feature 28 wherever capabilities are listed.
