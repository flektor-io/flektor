# Flektor distribution footprint review

**Reviewed:** 2026-11-13

**Scope:** downloaded and installed Flektor artifacts, consumer-linked binaries, and capability
packages. This review does not treat a source checkout or Cargo build cache as a published artifact.

**Follow-up:** [RFC PERF-07](../RFC/RFC-PERF-07-distribution-footprint.md) verified these findings
against the source and records which are adopted, which are closed, and the measurements taken. The
corrections are applied in the sections below.

**Closure status (2026-12-06):** PERF-07 is complete as a footprint proposal with evidence gaps
recorded. Its `authoring` profile reaches a 38.19% dependency-closure reduction on Windows. The
clean cross-target release baseline, Plugin SDK remeasurement, kernel Wasm measurement, and
`flektorctl` `.text` attribution remain unavailable; the latter's conditional split is not claimed as
triggered or rejected. Configured hard ceilings remain policy only until a clean artifact run records
measurements.

## Executive assessment

Flektor already has several sound distribution choices: the TypeScript package does not bundle native
libraries for every operating system; external connector implementations are kept out of the base
SDK; connectors can be installed as verified components; and the shared WebAssembly module is built
with a size-oriented profile and optimized before packaging. Those choices should remain the
foundation.

The plausible reductions are narrowing what a Rust consumer compiles and links, and (conditionally)
splitting the `flektorctl` composition. Smaller native Host profiles and moving heavyweight
providers to components were examined and are **not adopted**: the single native `runtime` profile
is fixed by 1.0 contracts, and the heavy providers are already outside the default installs.
Windows MSVC raw bridge and CLI binaries are now measured, but their archives and the CLI's
crate-attributed `.text` report are unavailable, so a complete release-size comparison remains
pending. The Windows consumer-side measurement shows that the `authoring` SDK profile removes 76
package names from `graph` (123 versus 199, 38.19%). The original review-machine comparison used a
different workspace count (176 versus 285); the Windows after measurement is recorded separately.

One size measurement was available locally: the packaged shared-core Wasm file is 1,618,327 bytes
raw, 558,696 bytes gzip-compressed, and 413,270 bytes Brotli-compressed. It is already far below its
configured ceiling, so additional effort on that module should follow evidence that the Wasm portion
is a meaningful share of a user's download.

The recommended direction is **a small default installation with signed, versioned, platform-specific
capabilities fetched or selected on demand**. That retains the available feature set while avoiding
the cost of distributing every capability to every user.

## What “distribution size” means

Several different sizes are easy to conflate:

1. **Per-user transfer:** bytes downloaded by one user for their operating system and selected
   capabilities. This is the primary optimization target here.
2. **Installed bytes:** the unpacked files retained by that user. A compressed archive can be small
   while its installed library is large.
3. **Release inventory:** the sum of all supported targets and optional packages published by
   Flektor. Supporting six platforms increases this total even though each user normally downloads
   only one platform artifact.
4. **Consumer binary size:** the executable produced when an application links the Rust SDK or CLI.
   Cargo features and linker reachability matter here.
5. **Source-package size:** the `.crate` or npm tarball downloaded by a package manager. Rust feature
   selection can greatly change a consumer build without removing source files from the `.crate`.
6. **Build and checkout size:** `target/`, generated packages, compiler caches, and the repository
   checkout. These affect developer machines and CI, but are not automatically part of a release.

The report separates these metrics. A change that shrinks one can leave the others unchanged or make
another one larger.

## Distribution map at the original PERF-07 baseline

| Artifact | Current packaging behavior | Size implications |
| --- | --- | --- |
| Rust SDK | The assembler emits standalone `flektor-sdk` and `flektor-plugin-sdk` crates. The SDK crate manifest includes source, tests, examples, and its build script. | Feature selection controls what a consumer compiles and links; it does not remove optional module source from the Cargo archive. The current size policy has measured-mode limits of 3,349,193 bytes for `flektor-sdk` and 96,476 bytes for `flektor-plugin-sdk`; these are policy values, not measurements of an artifact present in this worktree. |
| TypeScript SDK | At the PERF-07 baseline, `@flektor-io/sdk` published `dist` and small metadata files. Native libraries were downloaded for the current platform when a local Host was created; they were not embedded for all platforms in the npm tarball. | The SDK build also copied the shared-core Wasm module into `dist/wasm`, so the npm tarball included that module. A dry run of the then-current package contents measured a 1,135,596-byte tarball and 4,828,329 unpacked bytes. The 64 MiB hard ceiling was too broad to diagnose a moderate regression by itself. SDK-11 later changed the package to embed universal target archives. |
| Native Host bridge | The support inventory declares six target triples and the managed `runtime` and `service` profiles. Packaging creates a separate verified archive per target/profile, and TypeScript downloads the selected current-target profile. `runtime` remains the default; `service` adds in-process HTTP, Redis Cache, Data Validation, Decision Table, decimal, and OTLP. Linux service artifacts use jemalloc. | Per-user download avoids the six-platform aggregate. The service profile trades a larger selected artifact for local execution without provider sidecars. Current candidate sizes are preliminary dirty-build observations; clean archive sizes for all targets remain pending. |

SDK-05 recorded preliminary individual-file sizes for service candidates: macOS aarch64 library
57,051,728 bytes and process Host 67,319,752 bytes; Linux aarch64 library 47,206,872 bytes and
process Host 56,251,032 bytes; macOS x86_64 library 63,616,320 bytes and process Host 74,915,264
bytes; Linux x86_64 library 56,505,056 bytes and process Host 65,910,768 bytes. These measurements
came from different dirty candidates and are not paired release-archive comparisons against
`runtime`. They are not size-budget baselines; the per-target service budgets remain the
PERF-07 hard ceilings until a clean release matrix measures the packaged artifacts.
| `flektorctl` CLI | Release builds a target-specific `flektorctl` executable for each supported target and packages it separately. A Windows MSVC release executable measured 61,967,360 raw bytes; an archive was not produced. | Its Cargo package enables protocol, PostgreSQL, plugin host/manager, host support, HTTP, secrets, and the HTTP/S3 provider crates together. The pinned `cargo-bloat` report could not be produced, so crate attribution and the WP2 trigger remain unevaluated. |
| Connector components | The component manager and publication catalog support separately packaged connector components and target variants. Runtime preparation verifies packages before use; offline mode can require preprepared components. | This is the natural place for optional capabilities with large dependency trees. A project should obtain only the providers its declared workflows need, while a prepared offline bundle can still contain all selected providers. |
| Shared-core Wasm | The TypeScript build compiles with `release-size`, runs `wasm-bindgen`, then applies `wasm-opt`. | The artifact found locally is already compact relative to current limits. Keep size accounting, but prioritize larger artifacts first. |

The architecture already excludes external connector and infrastructure implementations from the base
SDK artifact. The remaining opportunities concern how SDK profiles and release compositions select
those pieces, not a need to collapse or discard Flektor's capabilities.

## Evidence and limits of this review

The existing artifact-size tool was run against the current worktree:

```sh
python3 scripts/internal/artifact_sizes.py \
  --profile sdk-pr \
  --output-dir /private/tmp/flektor-size-review-current
```

The worktree was already dirty when this review began. No existing source changes were edited, and no
native/Rust release artifact was rebuilt from the dirty tree.

It found this file under the TypeScript package's `dist` directory:

| Local artifact | Raw bytes | gzip bytes | Brotli bytes | Configured ceiling |
| --- | ---: | ---: | ---: | ---: |
| Shared-core Wasm | 1,618,327 | 558,696 | 413,270 | 67,108,864 raw; 33,554,432 gzip and Brotli |

The current npm package contents were also measured without running package scripts:

```sh
cd sdk/typescript/packages/sdk
npm pack --dry-run --json --ignore-scripts
```

The dry run reported a 1,135,596-byte tarball, 4,828,329 unpacked bytes, and 95 files. It uses the
`dist` directory already present in the worktree, not a fresh SDK build. The biggest unpacked file is
the 1,618,327-byte Wasm module; bundled ESM/CJS JavaScript and notices are the next-largest entries.
The measurement covers the package tarball only, not installed npm dependencies such as `koffi` and
Connect packages.

A later pass found locally built Rust crates under `target/package/`:
`flektor-sdk-1.0.0.crate` is 3,255,534 bytes (budget 3,349,193) and `flektor-plugin-sdk-1.0.0.crate`
is 109,329 bytes against a `measured` budget of 96,476 (98,405 with the 2% tolerance). The Plugin SDK
file is above its budget and its provenance is unknown; RFC PERF-07 requires a clean rebuild before
acting on it.

These are measurements of files already present in the worktree; they were **not rebuilt during this
review**, so they should not be read as release-candidate results. The artifact-size report marked
the Linux runtime bridge and both Rust tarballs as not measured because those release artifacts were
not staged locally. It also found no staged npm tarball; the separate npm dry run above measured the
current package contents. The size report was written outside the repository.

The release workflow already has broader accounting: it gathers Rust/npm/CLI/native/component
artifacts, measures raw and compressed sizes, records native crate composition with `cargo bloat`,
and uploads the reports. At the PERF-07 baseline, configured hard ceilings included 128 MiB raw /
64 MiB gzip for each native bridge, 256 MiB per CLI archive, 64 MiB per plugin archive, 64 MiB raw /
32 MiB compressed for Wasm, and 64 MiB for the npm tarball. SDK-11 later replaced the npm ceiling
with a 512 MiB hard ceiling for its universal tarball. These are ceilings, not evidence that the
artifacts currently approach those values.

The quarterly heavy-dependency script is useful for comparing feature builds and duplicate
dependencies. It performs clean and warm Cargo builds and records build outputs. Because it runs
ordinary `cargo build` rather than a release build, its `.rlib` and target-directory sizes should not
be treated as the final shipped executable size. Use the release artifact report and `cargo bloat`
for distribution decisions.

## Findings and opportunities

### 1. Rust SDK defaults are broad for the compiled consumer

The published SDK defaults to `graph`. That alias enables the full expression profile, Host,
protocol, egress, plugin manager, remote URLs, timezone schedules, and YAML. Connector packages such
as DataFrame, Python, SSH, Kafka, and PostgreSQL remain separately opt-in; the default is not literally
the all-features build. Still, applications that only author or validate workflows may compile
network and local-Host infrastructure they do not use.

**Measured:** the original review-machine comparison for `--features full,remote-url,schedules-tz,yaml`
had 176 unique `cargo tree -e normal` entries against 285 for `graph`. The committed Windows
`authoring` profile resolves 123 names against 199 for `graph`, a 76-name (38.19%) reduction; it
also excludes `sysinfo`. The removed names include `tonic`, `axum`, `hyper`, `reqwest`, `rustls`,
`prost`, `tar` and `zstd`. See the [Windows measurement](measurements/2026-11-17-perf-07-authoring-windows.md).

**Recommendation:** keep named capability presets but add a smaller authoring/validation profile
that does not imply protocol, Host startup, or egress. Preserve the current `graph` bundle for
existing users. If changing the default is desirable, do it only at a reviewed compatibility
boundary, or publish a separate minimal crate/profile. A new profile can reduce consumer compile and
link size without removing the richer profiles.

**Important limit:** changing Cargo defaults does little to shrink the SDK `.crate` itself because
its package include list contains the SDK source tree. It also does not shrink a prebuilt native Host
unless that Host is rebuilt with a narrower feature set.

### 2. The TypeScript local runtime had one native profile (amended by SDK-05)

**Original review evidence.** At the time of PERF-07, `ComponentRuntimeProfile` had one variant and
the component project/lock schemas, TypeScript manifest checks, and release tooling assumed a
single managed profile. An additional profile therefore required an explicit contract change and
release plan.

**Current decision.** SDK-05 adds the managed `service` profile before publication and records the
schema, SDK, cache-fingerprint, feature-composition, inventory, release-matrix, and size-budget
changes. `runtime` remains the default with its original features. The inventory also includes the
separate `testing` profile used by TypeScript TestSession.

The `runtime` feature enables `graph-code`, plugin hosting, PostgreSQL, and local secret adapters.
The `service` profile compiles HTTP, Redis Cache, Data Validation, Decision Table, decimal, and OTLP
in process and uses jemalloc on Linux. Its preliminary file sizes are recorded in SDK-05; clean
release archive measurements across all targets remain pending.

**Recommendation:** consider two or three curated profiles rather than publishing every Cargo
feature combination:

- **Local core:** Graph, stateless Host, and the bridge functionality required for local TypeScript
  adapters.
- **Code:** local core plus Code/VM support.
- **Durable/plugin:** PostgreSQL durability and plugin hosting, either together or as one additional
  profile if measured size justifies it.

Resolve the profile from explicit project/runtime requirements before downloading. Keep target,
profile, version, ABI, capability list, archive size, and digest in the signed/verified metadata and
cache key. Offline preparation should produce the same selected profile. This preserves the existing
runtime's capabilities while lowering the common per-user download; the cost is a larger release
matrix and more profile compatibility cases. Avoid creating profiles whose measured savings are
negligible.

### 3. Heavy providers are already optional all the way to installation

**Correction.** DataFrame, Python and Kafka are Rust SDK features that `graph` does not enable and
the loopback `runtime` profile does not include; the only connector archives with size budgets are
`flektor-http`, `flektor-s3`, `flektor-sql`, `flektor-shell` and `flektor-docker`. Moving the heavy
providers to components would not change any default install. The text below is retained as
context.

Several optional capabilities have dependencies that deserve individual size accounting:

- DataFrame uses Polars and Polars IO for CSV/Parquet, lazy, and streaming paths.
- Python provider uses Wasmtime with Cranelift.
- Kafka enables `rdkafka` with vendored SSL.
- PostgreSQL and S3 infrastructure introduce SQLx, TLS, and HTTP stacks.
- SSH, Kubernetes, Docker, and cloud providers bring their respective protocol/client stacks.

Their functionality is valuable, but putting them in a universal default binary charges every user
for functions only some workflows use.

**Recommendation:** where the provider contract allows it, publish these as signed sidecar or Wasm
components, selected from the project/component lock and downloaded for the current target only.
The current component manager already has verification, target selection, caching, and offline
preparation paths; extend those rather than inventing a second package system. Keep providers that
must share process memory or require strict low-latency calls embedded when measurements or semantics
justify it.

Moving a provider out of process is not free: it can add startup time, IPC latency, memory use, and
operational complexity. A Wasm package also does not eliminate the Wasm engine cost if that engine is
linked into the base Host. Prefer an external sidecar or a separate Wasm-enabled Host profile when
that yields a smaller common installation.

### 4. `flektorctl` needs its own composition-size review

The release job builds only the `flektorctl` binary, while its Cargo package declares a broad SDK
feature set plus HTTP and S3 providers. This can put server, storage, plugin, migration, and provider
code into the command-line application even when a particular command does not need all of it.

**Windows measurement:** the stripped release `flektorctl.exe` is 61,967,360 raw bytes and exceeds
25 MiB. The pinned `cargo-bloat` tool could not be installed, so the RFC's required 30% `.text`
attribution test was not measured and no composition split was triggered. See the
[Windows host artifact record](measurements/2026-11-17-perf-07-windows.md).

**Recommendation:** measure `flektorctl` with `cargo bloat --release --crates`, then separate
compositions if the linked result is large. A small remote/control CLI could contain the protocol
client and common command parsing; local-server, migration, component-preparation, and provider
commands could be separate binaries or installable extensions. Splitting manifests can also prevent
package-wide feature unification. Keep a full operations bundle available for users who want one
binary.

This is a strong candidate but remains a hypothesis until the release executable is measured. Rust's
linker may already discard large portions of dependencies that the executable does not reference.

### 5. TypeScript can separate remote use from local-native use (not adopted: measured small)

**Measured.** `du -sh sdk/typescript/node_modules/koffi` reports 1.9 MiB on the review machine.
RFC PERF-07 does not adopt the split and reopens it only if `koffi` exceeds 10 MiB installed. The
`./connect` remote-only subpath export already exists.

The npm package keeps native bridge libraries out of the tarball, which is already effective. The
package still has `koffi` as a required dependency even though `Flektor.connect()` does not download or
load a native bridge; `Flektor.create()` needs that local bridge. The package also includes the shared
Wasm utility module, currently about 559 KB when gzip-compressed. Since the SDK root registers these
shared utilities and authoring validation uses them, the Wasm module cannot simply be removed from
the common package without replacing that behavior.

**Recommendation:** if npm measurements show meaningful cost, isolate native-local startup and
`koffi` behind a separate local-runtime package or optional subpath dependency. Keep shared authoring
and validation utilities in the common package unless an equivalent implementation can be maintained
without duplicated semantics. Do not spend time splitting NestJS dependencies: they are already
optional peer dependencies. The current `nestjs` subpath is still included in `dist`; publishing it
as a separate package is a smaller, measurable follow-up if npm tarball size remains important.

The likely gain is smaller than slimming the native bridge or CLI, and package/module splitting has
compatibility and ergonomics costs. Decide from `npm pack` measurements and install tests for remote,
local, and NestJS users.

### 6. Native compiler settings are a secondary, measurable lever

The normal release profile already uses optimization level 3, thin LTO, one codegen unit, no debug
info, and symbol stripping. The repository also has a `release-size` profile using `opt-level = "z"`
and `panic = "abort"`; it is used for the Wasm SDK. Native Host release builds currently use the
normal release profile.

**Correction.** `apps/loopback/src/ffi.rs` wraps host operations in `catch_unwind`, so
`panic = "abort"` is not adopted for native artifacts. An `opt-level = "s"` build may be recorded
for comparison only.

**Recommendation:** compare normal release and size-oriented native builds on representative targets
before changing the release profile. Check execution throughput, startup, linker compatibility, and
FFI panic behavior. `panic = "abort"` prevents unwinding and can invalidate panic-containment
behavior at an FFI boundary, so do not enable it for the native bridge as a size-only toggle without
reviewing the ABI contract. Keep strip and LTO settings that already provide reliable savings.

Native host ZIP packaging already uses deflate level 9. Archive tuning is therefore unlikely to beat
feature/profile reduction, though raw and compressed sizes should both remain in the release report.

## Prioritized plan

| Priority | Work | Expected per-user impact | Main trade-off |
| --- | --- | --- | --- |
| 0 | Build and archive an exact size baseline for the released npm, Cargo, CLI, Wasm, bridge, and plugin artifacts. Add a `flektorctl` crate-composition report. | High information value; no runtime behavior change. | Requires complete, clean release artifacts across targets. |
| 1 | Add a narrow Rust authoring profile while preserving the current `graph` preset; measure which public default change belongs in a future compatibility boundary. | High for Rust applications linking the SDK; small effect on source `.crate` transfer. | More feature combinations and documentation. |
| 1 | ~~Add a small number of native Host profiles~~ Not adopted (contract-fixed single profile; see finding 2). | n/a | n/a |
| 2 | ~~Move the largest optional providers to components~~ Not needed: already outside default installs (finding 3). | n/a | n/a |
| 2 | Split CLI composition by responsibility if `cargo bloat` confirms dead weight in `flektorctl`. | Medium to high for CLI download and installed bytes. | More binaries and package maintenance. |
| 3 | ~~Separate local-native TypeScript dependencies~~ Not adopted: `koffi` measures 1.9 MiB (finding 5). | n/a | n/a |
| 4 | Compare `release-size` and archive settings for native artifacts. | Low to medium after composition is fixed. | Speed/diagnostic/FFI trade-offs and longer builds. |

The impact labels are qualitative priorities, not measured savings. They should be revised after the
baseline is complete.

## Measurement plan and acceptance criteria

1. **Record exact inputs.** For every run, capture source revision and dirty state, toolchain, target,
   feature/profile set, dependency lockfile, and whether the artifact was freshly built.
2. **Measure shipped bytes.** Run `artifact_sizes.py --profile release --check` on staged release
   artifacts. Report raw library bytes, archive/tarball bytes, gzip bytes, and Brotli where
   available. Count one target/profile per consumer scenario and separately report the sum of all
   published assets.
3. **Attribute large files.** Produce `cargo bloat --release --crates` reports for the native
   runtime profiles and each CLI binary. Use `wasm_size_report.py` for Wasm and the heavy-dependency
   report to compare optional Rust feature builds. Record both final executable size and build cache
   size without mixing them.
4. **Compare representative consumer scenarios.** At minimum: Rust authoring only; Rust local
   stateless Host; TypeScript remote client; TypeScript local Graph Host; TypeScript Code Host; durable
   PostgreSQL Host; one DataFrame and one Kafka provider workflow; and full `flektorctl`.
5. **Set budgets from repeated release artifacts.** Replace broad hard ceilings with measured
   baselines and reviewed tolerances where artifact production is deterministic. Keep separate
   ceilings for archive integrity and decompression safety; size budgets are not a substitute for
   those runtime limits.
6. **Preserve capability checks.** For every smaller profile, verify its advertised capability list,
   typed unsupported-feature errors, signatures/digests, ABI, offline component preparation, and
   clean-consumer installation. A smaller artifact must not silently omit a feature that its profile
   claims to include.

A successful size change should reduce the bytes for at least one named consumer scenario and should
not increase unrelated scenarios enough to outweigh that reduction. A smaller universal release
inventory is a separate goal from a smaller per-user install.

## Compatibility and safety constraints

- Rust feature names and defaults are part of the published compatibility surface. Review changes
  under [feature 24](../features/24-versioning-compatibility-and-contracts.md); do not silently change
  the 1.0 default profile.
- Keep target/profile manifests, ABI and contract version checks, archive bounds, SHA-256 checks, and
  signed component verification intact when making assets lazy or profile-specific.
- Preserve offline workflows by providing a deterministic preparation path for the exact target and
  capability lock, not by bundling every platform into each package.
- Do not change canonical serialization, persisted state, or wire contracts to save bytes without a
  versioned compatibility analysis. These are poor first targets compared with feature selection and
  package composition.
- Keep the full profiles available. The objective is to reduce the default cost, not to remove
  capabilities from Flektor.

## Sources reviewed

- [Architecture and package boundaries](../../ARCHITECTURE.md)
- [Rust SDK manifest](../../sdk/rust/Cargo.toml) and [Rust SDK guide](../../sdk/rust/src/README.md)
- [TypeScript SDK package](../../sdk/typescript/packages/sdk/package.json), [SDK guide](../../sdk/typescript/README.md), [Wasm packaging script](../../sdk/typescript/scripts/package-wasm.ts), and [local engine loader](../../sdk/typescript/packages/sdk/src/install-engine.ts)
- [Native Host support inventory](../../sdk/metadata/inventory/native-host-support.json) and [native Host packager](../../scripts/release/package_native_hosts.py)
- [CLI manifest](../../apps/cli/Cargo.toml) and [release workflow](../../.github/workflows/release.yml)
- [Size budgets](../../scripts/config/size-budgets.json), [artifact size tool](../../scripts/internal/artifact_sizes.py), and [heavy-dependency measurement script](../../scripts/internal/measure_heavy_dependencies.sh)
- [DataFrame provider manifest](../../connectors/dataframe/provider/Cargo.toml), [Python provider manifest](../../connectors/python/provider/Cargo.toml), and [Kafka provider manifest](../../connectors/messaging/provider/Cargo.toml)
- [Compatibility and versioning guide](../features/24-versioning-compatibility-and-contracts.md)
