# Flektor agent guide

This file is the working map for coding agents. `ARCHITECTURE.md` defines the architecture;
versioned contracts and owning source define observable behavior. Prefer the smallest verified
change in the correct owner.

## Read before work

- Check `git status --short` and inspect the diff for any file you will touch. Preserve existing
  user changes.
- Read [ARCHITECTURE.md](ARCHITECTURE.md) before changing crate boundaries, workflow semantics,
  persistence, scheduling, protocols, or SDK composition.
- Read [feature 24](docs/features/24-versioning-compatibility-and-contracts.md) before changing a
  published API, feature flag, serialized type, digest, protobuf, WIT interface, C ABI, or
  generated SDK artifact.
- Read the relevant section of [README.md](README.md) and [scripts/README.md](scripts/README.md)
  for toolchain, generated files, and validation. Do not load full guides without a task-specific
  reason.
- Public Rust API baselines live in `api/public-api/`. Dependency policy is in `deny.toml` and CI
  entry points are under `.github/workflows/`.

## Workspace map

- `engine/host-api` (`flektor-contracts`): canonical domain and port contracts, canonicalization,
  stable errors, and serialization invariants.
- `engine/core` (`flektor-core`): deterministic expressions, authoring validation, planning,
  built-in operators, host-free kernel interpretation, and the neutral extension seam.
- `engine/runtime` (`flektor-runtime`): deterministic execution, persistence coordination, queues,
  scheduling, runtime adapters, and composition.
- `plugins/api`: neutral JSON Schema profile used by workflow validation and data validation; Host
  API reexports the profile for workflow validation.
- `plugins/api` (`flektor-plugin-sdk`): neutral plugin and connector contracts. Host owns plugin
  invocation, hosting, and package management under `hosting/src/plugin_*`.
- `connectors/<id>`: independent connector contract; external I/O belongs in
  `connectors/<id>/provider`.
- `infrastructure/`: concrete storage, secrets, audit, and telemetry adapters.
- `hosting/` (`flektor-host`): in-process Host composition, authenticated transport, worker streams,
  PostgreSQL, and Host-owned provider support; `hosting/testkit` owns provider fault fixtures.
- `apps/loopback`, `apps/benchmarks`, `apps/cli`, `apps/playground`, and `apps/tests`: native
  service and local operations, cross-layer scenarios, measurements, and service test harnesses.
  The engine-host binary source lives under `apps/loopback/src/bin` in the `flektor-app-loopback`
  package.
- `hosting/src/code` and `hosting/code-contracts`: optional Code authoring, contracts, worker adapter,
  and VM.
- `sdk/rust` (`flektor-sdk`): published Rust facade over Contracts, Core, Runtime, Host, and Plugin
  SDK. Its public Rust API is the product boundary; private `pub` items can still be cross-crate
  contracts.
- `sdk/typescript`: published TypeScript SDK.
- `sdk/metadata`: SDK CI, conformance, generation, and inventory inputs.
- `contracts/1.0.0`: versioned schemas, protobufs, and fixtures.

## Dependency and design rules

- Dependencies point inward toward domain and neutral contracts. Core never depends on connectors.
  Connectors never depend on core implementation crates or one another. The plugin API stays
  transport-neutral.
- Put domain behavior in its owning type. Reuse constructors and validators instead of duplicating
  invariants in adapters or transports.
- Keep typed errors internally. Convert to strings, status codes, or JSON only at an external
  boundary and preserve stable error codes and classifications.
- Keep non-contract error messages free of sensitive request values. The error-message scanner
  rejects interpolation unless the owning code documents a narrow reason.
- Do not add a dependency, allocation, clone, `Arc`, `Box`, lock, or dynamic dispatch merely for
  convenience. State the ownership, concurrency, or performance reason.
- Tokio is the native async runtime. Composed platform-specific paths use `ExecutionPlatform` for
  spawning and waits. Preserve cancellation, deadlines, backpressure, idempotency, fencing, and
  deterministic replay.
- Non-loopback engine listeners require an authenticator. Preserve bearer-token propagation,
  bounded port-bridge startup, and cancellation for long-lived worker streams.
- Import every item with `use` at the top of its module (or of its inner `mod tests`) and refer to it
  by its short name. Inline `crate::`, `super::`, `self::` and workspace-crate paths are rejected by
  the architecture guard. When two items share a name, import the parent module or alias one of
  them instead of spelling the full path inline.
- Keep APIs narrow. A re-export must belong to the public facade that owns the API or be required by
  an explicit cross-crate contract; avoid facade-to-facade or lower-layer re-export chains.
- Production `unsafe` is restricted to `apps/loopback/src/ffi.rs`,
  `apps/process-launcher/src/loader.rs` (absolute-path loading of the adjacent bridge
  library for process mode), and
  `plugins/api/src/sandbox_linux.rs`, plus the recorded standalone Wasm guest allocator fixture
  and the benchmark-only counting allocator in `apps/benchmarks/benches/allocation_count.rs`.
  The architecture guard checks production, test, and fixture code. New `unsafe` elsewhere needs
  an explicit architecture reason. At FFI boundaries, document pointer ownership, lifetime,
  nullability, panic containment, and the matching free function.

## Change workflow

1. Identify the owning package and source paths. Use the nearest README and focused tests as the
   first evidence. For broad searches, use the repository `tgrep-search` skill when available, then
   verify matches with `rg` and source files.
2. Turn the request into observable acceptance criteria. Ask only when behavior or compatibility
   choices materially differ and cannot be inferred from this repository.
3. Change the owning layer. Add focused tests beside implementation, cross-module or public-contract
   tests under the owning crate's `tests/`, and cross-layer tests in `apps/playground` only when
   needed.
4. Update the most relevant current feature guide when behavior, availability, limits, or feature
   flags change. Keep `docs/features/README.md` synchronized with verified capability and source
   evidence. Update the connector inventory and its fiche when a connector changes.
5. Do not hand-edit generated files. Follow the source-to-output map in
   [scripts/README.md](scripts/README.md).

Permanent documentation, source comments, non-contract error/log messages, and commit messages are
written in English. Preserve contract strings, serialized values, and fixtures when editing
surrounding prose. Run `./scripts/check.sh docs` after changing permanent Markdown.

## Autonomous contributions

[CONTRIBUTING.md](CONTRIBUTING.md) owns the branch, commit, authorship, pull request and check rules
for people and agents. The rules here add what automation must do on top of them.

For owner-assigned implementation tasks in this checkout, an agent may create a dedicated branch,
validate the change, run `git commit -s` with the owner's configured Git identity, push that
branch to origin, open a pull request and monitor its checks. The owner authorizes the DCO
sign-off only for contributions they are entitled to submit under [CONTRIBUTING.md](CONTRIBUTING.md).
Respect narrower instructions in the task. Analysis, review and local-only requests do not
authorize publication. Never set or override identity, sign for other contributors, or certify
work of uncertain provenance. Stop and ask the owner if attribution or authority is unclear.
Never credit yourself in a branch, commit, pull request or comment.

1. Use [contribute.sh](scripts/README.md#autonomous-contributions) from the repository root.
   Start one assigned RFC or focused task per clean worktree with
   `./scripts/contribute.sh start feat/imp-02-postgres-evidence` (use a `type/slug` name for the
   assigned task). Resume an existing task on its own branch. Do not implement unrelated proposals
   or transfer someone else's changes into the task.
2. Inspect the diff, confirm scope, check for private data and run the required checks below.
   Use `submit` with an English Conventional Commit subject and every intended file named after
   `--`. It selects the checks automatically unless you name a validation suite. The helper signs off and pushes only to the
   same named task branch. Use `push` to retry a transport failure without another commit.
3. Use `pr` with a completed repository template and `monitor` to follow CI. Record actual
   evidence for the current SHA. Fix in-scope failures with additional signed-off commits
   on the same branch. Report a blocked or pending check accurately. If only an assistant account
   can publish, leave the body as a local draft for the owner.
4. Leave merge, auto-merge, branch deletion, tags, releases and publication of packages to
   the owner. Never push to main, force-push, rewrite shared history or disable hooks or gates.
   A request to prepare a PR does not authorize changing repository settings or credentials.

## Validation

- During Rust iteration, run `./scripts/check.sh fast <package>` and a focused test. A fast check
  compiles the owning library but not tests or other targets.
- For scoped local CI, run `./scripts/check.sh affected [--docs] <package>...`. Unknown or global
  changes still require the complete suite.
- Use `./scripts/check.sh plan` for an advisory owner, compiling-owner, risk, and validation-tier
  explanation. Follow [component development loops](docs/development/component-loops.md) for
  package-specific commands. The planner never executes checks or changes validation obligations.
- Before finishing, run `./scripts/check.sh`. For public API, contract, generated SDK, dependency,
  toolchain, or TypeScript-facing changes, also run the relevant `api`, `contracts`, `generated`,
  `dependencies`, or `msrv` suite.
- Run `git diff --check` and inspect the final diff. The final report states: the head SHA and the
  `tree_digest` from `./scripts/check.sh evidence`; the changed paths and, from
  `./scripts/check.sh plan`, their owners and compiling owners; every command actually run with its
  result (passed, failed, blocked) and, for test commands, the number of tests that ran; checks that
  could not run and why; and which evidence is deferred to CI for this exact SHA. A queued, stale or
  skipped CI run is "pending", never "passed". A test command that ran zero tests is not coverage.

The workspace MSRV is Rust 1.95.0. Normal development uses the toolchain pinned in
`rust-toolchain.toml`.

## Sensitive behavior

Treat canonical serialization and hashing, persisted state, replay, stable error codes, protocol
fields, SDK feature defaults, plugin verification, secrets/redaction, stream credit handling, and
FFI ownership as compatibility-sensitive. Treat validation, graph traversal, scheduling, journal
replay, caches, streaming, package verification, Wasm startup, and DataFrame operations as
performance-sensitive. Avoid speculative intermediate collections and benchmark behavioral
changes when the affected path has a benchmark.
