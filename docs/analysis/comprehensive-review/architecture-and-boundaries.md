# Architecture and boundaries

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the uncommitted working-tree changes present that day. Evidence labels follow the
[review method](README.md#evidence-labels): **[M]** measured here, **[V]** verified by reading source,
**[D]** stated by repository documentation and not re-verified, **[J]** reviewer judgment.

## Summary

Flektor's architecture is a deliberate hexagonal (ports and adapters) design with a deterministic
core, and it is one of the strongest parts of the project. Dependencies point inward, the domain
does not import the ports, connectors are isolated from the engine, and the rules are enforced by
scripts rather than by convention alone.

The weaknesses are not in the dependency direction but in how the code is packaged and composed:

1. Two module systems coexist. Cargo packages express the layers, while source-owner crates compile
   other packages' sources through `#[path]` and `include!`, and an AST assembler folds about 60
   private packages into two published crates. The result works, but it costs readability, tooling,
   compile parallelism, and about 29 tracked hidden re-export bridges.
2. The composition roots (`hosting`, `sdk/rust`) are large, and some configuration leaks into
   library layers through environment variables.
3. The domain model is data-centric: public fields, `Default` derives, and separate `validate()`
   calls carry the invariants instead of the types. A single `CoreError` enum of about 140 variants
   spans every layer's failure modes.

None of these blocks correct behavior. They matter because they raise the cost of every future
change and because, once published, several of them become part of the public contract.

## Architecture map

The table uses the review's static line counts (production lines exclude `tests/`, in-source test
modules, test-support files, benchmarks, the playground, and the cluster and Loom harnesses). They
are approximate [M].

| Layer | Packages | Production lines | Test lines | Responsibility |
| --- | --- | ---: | ---: | --- |
| Core | `engine/*` (domain, expressions, ports, application, extension-api, runtime, adapters, composition, host-api) | 175,972 | 131,864 | Workflow model, expressions, ports, validation and planning, deterministic runtime, core adapters |
| Plugins | `plugins/{api,runtime,host,manager,sandbox-linux}` | 25,023 | 16,209 | Neutral plugin contract, invocation, process/gRPC and Wasm hosting, signed packages, Linux sandbox |
| Connectors | `connectors/<id>` and `connectors/<id>/provider` | 42,268 | 32,670 | 15 connector contracts and their external-I/O providers |
| Infrastructure | `infrastructure/*`, `support/*` | 36,390 | 22,495 | PostgreSQL storage, secrets, OIDC, Redis, Kafka, S3 objects, audit, telemetry |
| Hosting and transport | `hosting`, `hosting/*`, `transport` | 51,985 | 41,782 | Host lifecycle, admin, ingress, gRPC/Connect services, worker streams, port bridge |
| Rust SDK facade | `sdk/rust` | 28,470 | 34,085 | Public API, managed sessions, test session, composition |
| Code extension | `extensions/code` | 5,888 | 4,727 | Code-first workflows, VM, codecs |
| Applications | `apps/*` | 18,384 | 55,207 | CLI, loopback Host and C ABI bridge, playground, benchmarks, cluster and Loom tests |

Totals: 1,464 tracked Rust files and 744,719 tracked Rust lines (`git ls-files`), of which 14,871
lines are the vendored `rdkafka` fork. The TypeScript SDK adds 86,774 tracked lines, repository
tooling 49,911 lines of Python in 212 files, and documentation about 2.9 MB of Markdown [M].

The workspace has 72 member packages and a `Cargo.lock` with 835 packages [M]. Two crates are meant
for publication: `flektor-sdk` and `flektor-plugin-sdk` ([ARCHITECTURE.md](../../../ARCHITECTURE.md)).

## Strengths

### Enforced inward dependencies

The layering in [ARCHITECTURE.md](../../../ARCHITECTURE.md) is checked by
`scripts/internal/check_layers.py` (crate and module edges) and `scripts/internal/check_architecture.py`
(1,831 lines; forbidden dependencies, re-export bridges, the SDK internal-symbol allowlist, unsafe
owners) [V]. A search for `crate::ports` in `engine/domain/src` returns no match, so the domain does
not reach into the ports even though both are compiled into the same crate [V]. Core crates do not
depend on SQLx, Polars, Wasmtime, Tonic, or Axum [D]. One nuance: `flektor-host-api`, which compiles
the domain and ports sources, declares an optional `reqwest` dependency behind its `http-egress`
feature, and the SDK's default `egress` feature enables it [V].

### Ports with role segregation and conformance kits

`ExecutionStore` in `engine/ports/src/ports/execution/store.rs` is an aggregate of eight role traits
(`ExecutionWorkflowRegistryStore`, `ExecutionControlReceiptStore`, `ExecutionJournalStore`,
`ExecutionClaimsAndGatesStore`, `ExecutionMessageUpdateStore`, `ExecutionFlowControlStore`,
`ExecutionEventIngressStore`, `ExecutionRetentionStore`) with a blanket implementation [V]. This is
a correct application of interface segregation: a consumer can depend on the one role it needs.
`flektor_sdk::testing::conformance` exposes shared conformance scenarios for state, promise,
activation, control receipts, and audit stores, so an adapter author can prove behavior against the
same scenarios the first-party adapters use [V].

### Transport-neutral extension contracts

The plugin API (`plugins/api`) exposes a small core: `OperatorHandler::invoke(Invocation)` and
`ConnectorPackage { manifest, operators }`, plus capability and payload traits [V]. Connector
contracts never depend on another connector or on core implementation crates; external I/O lives in
co-located `provider` packages [D]. The Code extension reaches the runtime only through the opaque
owner-key and artifact seam in `engine/extension-api` [D].

### A deterministic, contract-driven core

Durable execution uses canonical digests, replay hashes, fencing tokens, leases, idempotent start,
compare-and-set receipts, and transactional outboxes [D]. The contracts are versioned in
`contracts/1.0.0` (160 files: JSON schemas, protobufs, an error catalog of 324 codes, limits,
capability matrices) and checked against generated SDK output [V]. Few open-source workflow engines
treat their persisted and wire formats with this level of discipline [J].

### Explicit composition bundles

Host composition groups ports by family (`PersistenceBundle`, `QueueBundle`, `ObservabilityBundle`)
and states that one family never silently supplies another's guarantees [D]. This prevents a common
failure in embedded engines, where a convenient in-memory default leaks into production.

## Weaknesses

### AR-01: Two module systems [V]

`engine/host-api/src/lib.rs` compiles the domain and ports sources with
`#[path = "../../domain/src/mod.rs"] mod domain_owner;` and
`#[path = "../../ports/src/mod.rs"] mod ports_owner;`. The `flektor-domain` and `flektor-ports`
packages are facades that re-export `flektor-host-api`, so that every internal edge resolves to one
type identity. Crate roots such as `engine/runtime/src/lib.rs` and `engine/application/src/lib.rs`
end with `include!("mod.rs")`, and declare aliases such as `pub(crate) use crate as core_runtime;`
so the same source compiles both as a workspace crate and as a module inside the assembled SDK.

Consequences:

- The domain and ports (about 60,000 production lines) form one compilation unit, and their
  separation is guaranteed only by scripts.
- A reader cannot infer the module tree from the file tree. Paths such as
  `crate::core_runtime::engine::...` or `crate::application::internal as planner` are aliases.
- `docs/architecture/hidden-bridges.md` tracks 29 hidden re-export bridges, most of them marked
  "Retained" with a retirement condition that depends on the assembler.
- The `sdk/rust/src/lib.rs` facade needs `#[allow(dead_code, unused_imports)]` on embedded modules,
  and the assembled package compiles with dead-code warnings in non-default profiles (2 warnings
  with default features, 9 with `authoring`) [M].

This design exists for good reasons: one published artifact, private internals, and stable type
identity. The cost is that every structural refactor must satisfy Cargo, the assembler, the
architecture checker, the hidden-bridge inventory, and the API baseline at the same time [J].

### AR-02: One published crate of 484,029 lines [M]

The assembler emits `target/assembled/flektor-sdk` with 891 Rust files and 484,029 lines in `src/`.
Feature flags select what compiles, but a consumer still compiles one very large crate on a single
critical path. A consumer build measured for this review (method in
[library adoption and publication](library-adoption-and-publication.md#measured-consumer-build-cost)):

| Command (cold target directory) | Wall time | `flektor-sdk` unit | Peak RSS |
| --- | ---: | ---: | ---: |
| `cargo check --lib`, default features | 57.2 s | 47.6 s | 4.9 GB |
| `cargo build --lib`, default features, debug | 84.0 s | 75.4 s | 8.0 GB |
| `cargo check --lib --no-default-features --features authoring` (after the above) | 26.2 s | — | 3.2 GB |

The `flektor-sdk` unit is 83–90% of the wall time; the 300 dependency units compile in parallel
around it. Splitting the published artifact into a few crates (for example contracts, core, host)
would let Cargo parallelize and let authoring-only consumers skip the Host entirely [J].

### AR-03: Very large composition roots [V]

`hosting` (23,889 production lines), `sdk/rust` (28,470) and `apps/cli` (12,134) are composition
roots, yet they contain substantial behavior: `hosting/src/admin.rs` alone has 2,777 production lines
and two functions of about 400 lines. `HostOptions` is `#[non_exhaustive]`, which is correct, but it
still exposes 64 public, mutable fields in the SDK API baseline
(`api/public-api/flektor-sdk/default.txt`), so the type and meaning of each field is public contract.
A composition root should mostly wire; when it grows this large, it becomes a second application
layer that the architecture rules do not cover [J].

### AR-04: Configuration read from the environment inside library layers [V]

`engine/runtime/src/engine/wiring.rs` reads `FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT`,
`FLEKTOR_ENGINE_CLUSTER_ID`, `FLEKTOR_ENGINE_POD_UID`, and `FLEKTOR_ENGINE_CONTRACT_DIGEST`
directly. Outside binaries and tests, `env::var` appears 4 times in `engine/runtime`, 4 in `hosting`,
4 in `transport`, 9 in `sdk/rust`, and 26 in `plugins` (the plugin count is mostly the intended
parent-to-sidecar channel). For an embedded library this is hidden configuration: two Hosts in one
process cannot receive different values, and a consumer cannot discover the knobs from the API.
The composition root should read the environment once and pass typed options inward [J].

### AR-05: In-process embedding still goes through a network protocol [D]

`Flektor::create` starts a local Host that the SDK reaches through an authenticated loopback
protocol, both in `in_process` and `process` modes
([limitations](../../features/28-limitations-and-absent-capabilities.md)). The loopback
bridge spawns Host threads with 64 MiB stacks (`HOST_THREAD_STACK_BYTES` in
`apps/loopback/src/lib.rs`) and allows at most four Hosts per process [V]. The design gives one code
path for local and remote Hosts and real authentication, but an embedded consumer pays
serialization, socket, and thread costs on every call, and needs an environment where loopback
listeners are allowed. A direct in-process transport behind the same service trait would keep the
single semantic path without sockets [J].

### AR-06: Data-centric domain model [V]

Core state types expose their fields publicly and derive `Default`. `ExecutionRef` has public
`execution_id: String` and `run_id: String`, a validating constructor `ExecutionRef::new`, and a
`Default` derive, so `ExecutionRef::default()` or a struct literal bypasses the length and shape
checks. `ExecutionView` (`engine/domain/src/state/snapshot/durable.rs`) has 39 public fields,
and code outside the state types assigns `WorkflowStatus` or `NodeStatus` values directly in 40
places outside tests (30 of them in `engine/runtime`, the rest in adapters, ports, and domain
migration). Invariants therefore live in `validate()` methods that callers must remember to run. This is
the "anemic domain model" trade-off: it keeps serialization simple and replay explicit, but it moves
invariant enforcement from the compiler to code review [J].

### AR-07: A single error enum for all layers [V]

`CoreError` (`engine/domain/src/error/core.rs`, 709 lines) has 138 variants that cover
domain validation, schedules, deployment builds, migrations, queues, storage, adapters, and
authorization. Seventeen variants carry an untyped `String` (`PolicyRejected(String)`,
`InvalidCommand(String)`, `Store(String)`, `Queue(String)`, `Message(String)` and others). The enum
is not `#[non_exhaustive]` and is re-exported at the SDK root. The stable error-code catalog in
`contracts/1.0.0/errors.json` remains the external contract, which is good, but inside Rust the god
enum couples every layer to every other layer's failure vocabulary [J].

### AR-08: A wide feature-flag surface [V]

The development SDK manifest declares 54 features; the assembled package keeps 24. The default
`graph` feature implies `host`, `protocol`, `egress`, `plugin-manager`, `remote-url`,
`schedules-tz`, and `yaml`, which brings in Axum, Hyper, Tonic, Reqwest, Rustls, Prost, `tar`, and
`zstd` for every default consumer. Inside crates, module trees are gated repeatedly; for example,
`engine/expressions/src/lib.rs` repeats `#[cfg(any(feature = "full", not(feature = "lite")))]` on
every module.

## Clean Architecture and SOLID assessment

| Principle | Assessment | Evidence |
| --- | --- | --- |
| Dependency rule (inward dependencies) | Strong | Layer checker; no domain-to-ports references [V] |
| Entities isolated from frameworks | Good with one caveat | Domain depends on `serde`, `chrono`, `serde_json` only through host-api; the host-api crate that compiles it also pulls `tokio`, `ring`, and optional `reqwest` for the ports [V] |
| Use cases separated from delivery | Good | Application and runtime own planning and execution; transports translate at the edge [D] |
| Interface adapters | Strong | Ports, adapters, providers, conformance kits [V] |
| Frameworks and drivers at the edge | Strong for storage and connectors; weaker for configuration | Environment reads in runtime and hosting (AR-04) [V] |
| Single responsibility | Mixed | 800-line functions and 3,000-line files in the runtime and composition roots [M] |
| Open/closed | Strong for operators and storage; weak for public types | Operators and adapters plug in; few `#[non_exhaustive]` types make public evolution breaking [V] |
| Liskov substitution | Strong | Conformance kits test substitutable stores [V] |
| Interface segregation | Strong for execution storage; weak for configuration | Role traits versus a 64-field `HostOptions` [V] |
| Dependency inversion | Strong | `Arc<dyn Port>` injection throughout the engine [V] |

## Recommendations

| ID | Recommendation | Effort | Notes |
| --- | --- | --- | --- |
| AR-R1 | Decide the long-term packaging model explicitly: keep the assembler but emit three to five crates (contracts, core, host, SDK facade, plugin SDK), or publish real Cargo packages and retire the source-owner `#[path]` trick. Record the decision as an ADR before 1.0 freezes the surface. | L | Removes most hidden bridges; enables parallel builds |
| AR-R2 | Move environment reads to composition roots and pass typed options inward. Add an architecture-check rule that rejects `env::var` outside binaries, tests, and the sidecar bootstrap. | S | Behavior-neutral |
| AR-R3 | Add a direct in-process transport for `in_process` mode that calls the same service implementation without sockets; keep loopback for `process` and remote modes. | M | Measure before and after with the PERF lanes |
| AR-R4 | Introduce validated newtypes with private fields for identifiers and critical state (see [code quality](code-quality-and-rust-patterns.md)). Use `#[serde(transparent)]` to keep the wire format. | M–L | Contract-neutral if serialization is unchanged |
| AR-R5 | Split `CoreError` by layer (domain validation, storage, scheduling, deployment, authorization) with `From` conversions to a boundary error that carries the stable code. Mark public error enums `#[non_exhaustive]`. | M | Error codes stay the contract |
| AR-R6 | Group `HostOptions` into nested, validated option structs (listeners, limits, storage, security, plugins) behind a builder, so individual field types stop being public contract. | M | Public API change; do it before publication |
| AR-R7 | Keep the hidden-bridge inventory, but add a target date and owner to each "Retained" row and count bridges as a health metric in CI. | S | Makes the debt visible |
