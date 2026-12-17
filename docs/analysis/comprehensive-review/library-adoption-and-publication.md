# Library adoption and publication readiness

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. Evidence labels: **[M]** measured here,
**[V]** verified by reading source, **[D]** documented in the repository, **[J]** judgment.

## Verdict

Flektor can be used as a library today **from source**, by early adopters who accept a large
compile footprint and a fast-moving API. It is **not ready to be published as a stable 1.0
library**, for three groups of reasons:

1. **Release gates that only owners can close** are still open: registry ownership, signing and
   publication environments, the security contact, trust roots, and real-artifact evidence on each
   platform ([REL-00](../../RFC/RFC-REL-00-1-0-release-prerequisites.md)) [D].
2. **Packaging defects that would ship to every consumer**: exact dependency pins, a contributor
   README as the crate README, no crate-level documentation, no docs.rs configuration, a broken
   code sample in the SDK guide, and dead-code warnings in non-default profiles [M] [V].
3. **A public API that is too large and too rigid to freeze**: about 10,300 lines of API baseline,
   few `#[non_exhaustive]` types, public hidden modules whose shape the baseline does not record,
   and low rustdoc coverage. Freezing this as 1.0 under strict semver would force either frequent
   major versions or an API that cannot evolve [M] [J].

The recommended path is to fix the packaging defects, curate and shrink the surface, and publish
the first registry release as **0.x** (or as a clearly labeled preview), keeping the protocol and
persisted contracts at their own `1.0.0` version. Promote to 1.0 after real consumers have used it.

## Feasibility by scenario

| Scenario | Feasibility today | Main conditions and risks |
| --- | --- | --- |
| Rust: author, validate, digest, and explain workflows offline (`authoring` profile) | Good | Compile cost (one 484,000-line crate); sparse API docs |
| Rust: embedded stateless engine inside a service (`Flektor::create`) | Feasible with caveats | Loopback listeners required; 8 MiB stacks for test sessions; library code reads environment variables; terminal results kept in memory for 5 minutes (256 by default); up to four Hosts per process |
| Rust: durable execution on PostgreSQL (`postgres` feature) | Early-adopter only | Real-service recovery evidence and the PostgreSQL failure window (REL-00 V3, V12) are open; migrations are explicit |
| Rust: custom operators and connectors | Good | Small `OperatorHandler` trait; schemas written as JSON maps by hand; `async_trait` required |
| Rust: custom durable storage backend | Not practical | `ExecutionStore` alone is eight role traits with 81 methods, plus queue, activation, promise, and other port families; the conformance kit helps but the surface is large |
| TypeScript: local Host from Node | Narrow | Node 22.13+; native runtime downloaded on first use; selected floor is macOS 15 on Apple Silicon and Linux glibc 2.39 (x86_64, aarch64); no musl |
| Rust or TypeScript client of a remote Host (`Flektor::connect`) | Good | Someone must operate the Host; remote connect does not download the native runtime |
| Browser or other Wasm targets | Not supported | Only Code VM bindings exist for Wasm |
| Serverless functions | Limited | Cold start of a managed Host, runtime download in TypeScript, loopback listeners |
| Multi-tenant SaaS with untrusted tenants | Limited | One Host and process per trust boundary is the documented model |

The glibc 2.39 floor excludes several common server bases, such as Debian 12 (2.36), Ubuntu 22.04
(2.35), RHEL 9 and Amazon Linux 2023 (2.34), including the Debian 12 based Node images still in wide
use. The Rust SDK compiles from source and is not bound by this floor [J].

## Consumer experience: Rust

### Installation and build

The quickstart adds `flektor-sdk = { version = "1.0", features = ["testing", "yaml"] }` and uses
default features. The published crate packages the generated protobuf code, so consumers no longer
need `protoc` (`build.rs` only requires it for workspace builds) [V].

#### Measured consumer build cost

Environment: Apple Silicon, 18 cores, 48 GiB RAM, macOS, `rustc 1.97.1`, offline registry cache, a
cold `CARGO_TARGET_DIR`. The assembled crates from `target/assembled/` were copied to a scratch
directory, `flektor-plugin-sdk` was patched in by path, and the following commands ran in sequence
under `/usr/bin/time -l` [M]:

| Command | Wall time | `flektor-sdk` unit | Peak RSS | Warnings |
| --- | ---: | ---: | ---: | ---: |
| `cargo generate-lockfile --offline` | 1 s | — | — | 408 packages locked |
| `cargo check --lib` (default features) | 57.2 s | 47.6 s | 4.9 GB | 2 |
| Re-check after touching `src/lib.rs` | 8.9 s | — | 3.2 GB | — |
| `cargo check --lib --no-default-features --features authoring` | 26.2 s | — | 3.2 GB | 9 |
| `cargo build --lib` (debug, default features) | 84.0 s | 75.4 s | 8.0 GB | 2 |

The SDK crate itself is 83–90% of the wall time because it compiles on one critical path while about
300 dependency units compile in parallel around it. On a typical 4-core CI runner the dependency
phase slows down and the single SDK unit does not get faster, so the absolute figures will be higher;
they were not measured here. A release build with the workspace's thin LTO was not measured. The 8 GB
peak for a debug build matters for CI runners and developer laptops that compile several crates in
parallel [J].

The warnings are dead code under the published feature profiles (for example `locate_cli_host` and
`decode_frame` in `hosting/managed_host_process` with default features; unused tenant egress policy
types and constants with `authoring`). Registry consumers do not see them because Cargo caps lints
for dependencies, but they show that the published profiles are not linted individually; workspace
Clippy runs with `--all-features` [M] [V].

### Dependencies of the published manifest [V]

From `target/assembled/flektor-sdk/Cargo.toml`:

- **Exact pins:** `sqlx-core = "=0.9.1"`, `sqlx-postgres = "=0.9.1"`, and `ethnum = "=1.5.3"`.
  An exact requirement in a library forces every crate in the consumer's graph onto that exact
  version; an application that already uses another `sqlx` 0.9.x cannot resolve. Exact pins belong
  in the application lockfile, not in a library manifest. `flektor-plugin-sdk = "=1.0.0"` is a
  lockstep pin between sibling crates and is acceptable.
- **Mandatory dependencies for every profile** include `sysinfo`, `ring`, `chrono-tz`, `quick-xml`,
  `regex`, `blake3`, `sha3`, `fasteval`, `hashlink`, `xxhash-rust`, and the Unicode crates, even for
  authoring-only use.
- **Default features** (`graph`) add Axum, Hyper, Tonic, Reqwest, Rustls, Prost, `tar`, and `zstd`.
  The Rust API guidelines favor minimal defaults; most libraries make the server and transport
  stacks opt-in. The `authoring` profile already exists and removes 76 of 199 dependency packages
  ([distribution footprint](../distribution-footprint.md)).

### Runtime requirements an embedder inherits [V] [D]

- Tests that use `TestSession` need an 8 MiB thread stack (`RUST_MIN_STACK=8388608`); the managed
  Host runs threads with 64 MiB stacks. A consumer with default 2 MiB Tokio worker stacks risks a
  stack overflow, which aborts the process ([code quality CQ-06](code-quality-and-rust-patterns.md)).
- `Flektor::create` starts a Host and talks to it over an authenticated loopback protocol even in
  `in_process` mode; sandboxes that forbid loopback listeners cannot use it.
- Library code reads `FLEKTOR_ENGINE_*`, `FLEKTOR_WORKER_CONCURRENCY`, and other environment
  variables ([architecture AR-04](architecture-and-boundaries.md)).
- Several caches are process-wide singletons shared by all Hosts in a process
  ([limitations](../../features/28-limitations-and-absent-capabilities.md)).
- Panic containment in `in_process` mode depends on an unwinding build; `panic = "abort"` in the
  consumer's profile turns an operator panic into a process abort.

### API ergonomics [V]

The happy path is short and idiomatic: parse a `Workflow`, `Flektor::create(Scope::new(...))`,
`register`, `run`, `close`. `TestSession` with a manual clock and scripted handlers is a strong
testing story. Friction points:

- Errors are well classified but the Rust facade exposes `CoreError` with 138 variants and 17
  untyped `String` payloads at the crate root.
- `HostOptions` is `#[non_exhaustive]` (correct) but has 64 public fields. External crates cannot use
  a struct literal with `..Default::default()` for a non-exhaustive struct, yet the SDK guide shows
  exactly that.
- Custom operator descriptors are built from `Map<String, Value>` JSON Schemas; a typed derive
  would remove most of this code (see [simplification and extension](simplification-and-extension.md)).

## Consumer experience: TypeScript

`@flektor-io/sdk` (1.0.0, public) bundles the private `@flektor-io/*` workspace packages it imports
(`client`, `core`, `types`, `contracts`, `nestjs`, `code`, `runtime`, `plugins`, `plugin-host`) through
`alwaysBundle` in `tsdown.config.ts`, and depends on
`@bufbuild/protobuf`, `@connectrpc/connect`, `@connectrpc/connect-node`, and `koffi` [V]. A local
Host downloads a target-specific native runtime on first use, verifies it against a release
manifest and SHA-256, caches it under the platform cache directory, supports an offline mode and an
HTTPS mirror (`FLEKTOR_NATIVE_RUNTIME_BASE_URL`), and loads it through `koffi` FFI [V]. The Windows
release bridge library measured 58.8 MB raw ([distribution footprint](../distribution-footprint.md)).

This works, but it departs from the convention used by most native Node packages (per-platform
packages selected through `optionalDependencies`, as esbuild and similar tools do). That convention
lets lockfiles pin integrity, lets private registries mirror the binaries, and avoids a network
fetch at application start, which matters in locked-down CI and production images [J].

`@flektor-io/authoring` (0.1.0) is also marked public and experimental. The SDK declares optional
NestJS peers at `^12.4.0`, while the private `@flektor-io/nestjs` package it bundles declares
`^11.0.0` [V]; the published range should match what the bundled code was tested against.

## Public API and semver readiness

| Indicator | Value | Source |
| --- | --- | --- |
| API baseline lines (default / all features / no default) | 10,287 / 11,654 / 2,762 | `api/public-api/flektor-sdk/*.txt` [M] |
| Public structs / enums / traits, unique names | 176 / 50 / 3 | Default baseline; re-exported items appear once per path in the file [M] |
| Function lines, counting every re-export path | 2,572 | Default baseline [M] |
| `#[non_exhaustive]` structs / enums, unique names | 12 of 176 / 2 of 50 | Default baseline [M] |
| `pub use` re-export lines whose target shape is not expanded | 293 (246 unique names) | Default baseline [M] |
| `flektor-plugin-sdk` baseline lines | 1,882 (default) | [M] |
| Documented public items, SDK facade | about 26% | [code quality CQ-09](code-quality-and-rust-patterns.md) [M] |
| SemVer gate | Skipped until a release tag exists | `scripts/internal/check_semver.sh` [V] |

Three structural issues:

1. **Rigid types.** Only `FlektorError` and `FlektorConnectionError` among the 50 public enums, and
   12 of the 176 public structs (mostly authoring profiles, diagnostics, and `HostOptions`), are
   `#[non_exhaustive]`. Adding a variant to any other enum, or a public field to any other struct
   with public fields, is a breaking change. `ExecutionStatus`, `HostLifecycle`, `ScheduleStatus`,
   `BatchState`, `PackageState`, and similar state enums are exactly the types that grow.
2. **Hidden but reachable modules.** The crate root declares `#[doc(hidden)] pub` modules and
   aliases (`domain`, `contracts`, `application`, `core_runtime`, `engine_core`, `engine_api`,
   `expressions`, `json_schema`, `protocol_impl`, `plugin_host`, provider modules, and others).
   Consumers can depend on them, rustdoc does not show them, and tools that read rustdoc JSON
   (`cargo-public-api`, `cargo-semver-checks`) treat them as hidden. Root re-exports such as
   `pub use crate::engine_core::internal::CoreError` appear in the baseline only as a `pub use` line,
   so a change to `CoreError`'s variants does not change the baseline.
3. **No sealed traits.** Any public trait can be implemented downstream, so adding a required method
   is breaking even for traits that are not meant to be implemented by users.

## Packaging and documentation defects [V]

| Defect | Evidence | Fix |
| --- | --- | --- |
| Crate README is the workspace README | `target/assembled/flektor-sdk/README.md` is the 5,575-byte root README with contributor guidance and 25 repository-relative links | Write a consumer README for each published crate |
| No crate-level docs in `flektor-sdk` | `src/lib.rs` has no `//!` lines; docs.rs landing page would be empty | Add a crate guide with the quickstart as a compiled doctest |
| No docs.rs configuration | No `[package.metadata.docs.rs]`; no `doc(cfg)` annotations | Document all public features and label feature-gated items |
| SDK guide sample does not compile | `sdk/rust/src/README.md` lines 125–133: `.into` without parentheses, `Ok()` instead of `Ok(())`, and a struct literal for the non-exhaustive `HostOptions`; the same `Ok()` appears near line 309 | Compile guide snippets in the documentation verifier |
| Discovery metadata missing | No `keywords`, `categories`, or `documentation` in either manifest | Add them |
| Placeholder security contact | `SECURITY.md` contains `SECURITY_CONTACT` (REL-00 B4) | Owner action A5 |
| Empty changelog | `CHANGELOG.md` only explains that notes are generated from tags | Generate the first entry with the release |

## Publication blockers

Owner and evidence gates from [REL-00](../../RFC/RFC-REL-00-1-0-release-prerequisites.md), not
re-verified here [D]:

- **Part A (owners):** branch and signed tag (A1), release environments and dispatch runs (A2),
  crates.io and npm ownership and trusted publishing (A3), production trust roots (A4), private
  vulnerability reporting and contact (A5), provider credentials (A6), external-state inventory
  (A7), explicit approval (A8).
- **Part B (repository checks):** six-target tarball gate (B1), Buf 1.73.0 checks (B2), refreshed
  advisory gate (B3), release placeholder guard (B4).
- **Part C (coverage):** full and specialized suites (V1), clean consumers on every declared
  platform from real artifacts (V2), real providers (V3, V9), worker streams over real networks
  (V4), performance claims (V5), licenses and data handling (V6), engine reproductions (V7), Linux
  and Windows behavior (V8), remaining semantics (V10), external state (V11), PostgreSQL recovery
  window (V12).
- **Part D:** glibc and macOS baselines and pre-download rejection (H30).

Additional blockers found in this review [M] [V]:

| ID | Blocker | Severity |
| --- | --- | --- |
| PUB-01 | Exact `sqlx` and `ethnum` pins in the published manifest | Must fix |
| PUB-02 | Consumer README, crate docs, docs.rs metadata, discovery metadata | Must fix |
| PUB-03 | Broken guide sample; guide snippets not compiled | Must fix |
| PUB-04 | Decide the version: 0.x preview or a curated 1.0 surface | Must decide |
| PUB-05 | Exhaustive public enums and structs; hidden reachable modules; unsealed traits | Must fix before 1.0 |
| PUB-06 | Per-profile lint of the assembled crate (`default`, `authoring`, `no-default`) with `-D warnings` | Should fix |
| PUB-07 | Stack-size requirement removed from consumer documentation | Should fix |
| PUB-08 | Glibc floor reconciled with the target audience; musl decision | Should decide |
| PUB-09 | NestJS peer range consistent with the bundled integration | Should fix |
| PUB-10 | Minimal-versions check of the published manifests | Could add |

## Recommended publication strategy

1. **Decide the version semantics.** Keep `contracts/1.0.0` as the protocol and persistence version,
   and publish the crates and npm package as `0.1.0` (or `1.0.0-preview.N`). This keeps the wire
   promise while allowing the Rust and TypeScript surfaces to change from real feedback [J].
2. **Fix the packaging defects** (PUB-01 to PUB-03, PUB-06) and run a clean-consumer build from the
   packaged artifacts on each selected platform (REL-00 V2).
3. **Curate the surface.** Make the `graph` default lighter or default to `authoring`; remove or
   make crate-private every hidden module that consumers do not need; mark growing enums and
   option structs `#[non_exhaustive]`; seal traits that are not extension points; reach a documented
   share of the public items that the team sets as a gate.
4. **Publish `flektor-plugin-sdk` first.** It is small (1,882 baseline lines), already documented at
   crate level, and is the contract third parties need to write operators.
5. **Publish the SDK as a preview** with an explicit support statement (platforms, PostgreSQL scope,
   no performance promise), then collect adoption evidence before declaring 1.0.
6. **For TypeScript**, consider per-platform optional packages for the native runtime and an older
   glibc baseline (or a static musl build) before targeting server deployments broadly.
