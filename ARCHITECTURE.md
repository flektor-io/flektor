# Architecture

This document records the existing architecture and the constraints that keep it stable. It is not
a proposal to add new layers.

## System shape

Flektor separates workflow semantics from execution infrastructure and public integration APIs.
Dependencies point inward toward stable, transport-neutral types:

```text
flektor-runtime ──> flektor-core ──> flektor-contracts ──> flektor-plugin-sdk
       │                    ▲                ▲
       └────────────────────┴────────────────┘

flektor-host ──> flektor-runtime + flektor-core + flektor-contracts + optional integrations
flektor-sdk ──> flektor-host + flektor-runtime + flektor-core + flektor-contracts + flektor-plugin-sdk

connectors ──> flektor-plugin-sdk (+ flektor-contracts where shared contracts are needed)
flektor-cli ──> flektor-sdk + first-party providers
```

Composition roots—the SDK, Host, bindings, and playground—may depend on several lower layers.
Lower layers must not depend back on a composition root. Connectors do not depend on Core
implementation crates or one another.

## Cargo packages, source modules, and entry points

The root `Cargo.toml` is a virtual workspace manifest. Six manifests define publishable Rust owners:
`flektor-contracts`, `flektor-plugin-sdk`, `flektor-core`, `flektor-runtime`, `flektor-host`, and
`flektor-sdk`. They compile directly from their source directories; there is no assembly step or
standalone `flektor-kernel` package. The SDK's optional `kernel` feature reexports the host-free
interpreter owned by `flektor-core`.

| Area | Verified entry point | Composition |
| --- | --- | --- |
| Rust SDK | `sdk/rust/Cargo.toml`, `sdk/rust/src/lib.rs` | Publishable `flektor-sdk` facade. It exposes the curated authoring, runtime, protocol, plugin, Code, and optional kernel APIs while depending directly on the owner packages. |
| SDK authoring Wasm bindings | `sdk/wasm-authoring/Cargo.toml`, `sdk/wasm-authoring/src/lib.rs` | Private TypeScript authoring composition root. It packages the public Rust SDK comparison API to keep TypeScript behavior identical, and calls the decision-table connector directly without adding connector implementation to the published Rust SDK. |
| Contracts | `engine/host-api/Cargo.toml`, `engine/host-api/src/domain/`, and root contract modules | Publishable `flektor-contracts` owns canonical domain and port source types directly; migration-only owner wrappers were removed. |
| Plugin SDK | `plugins/api/Cargo.toml`, `plugins/api/src/` | Publishable `flektor-plugin-sdk` owns neutral plugin contracts, JSON Schema, plugin protocol types, and the private Linux sandbox module. The Rust SDK reexports its public contract as `flektor_sdk::plugins::api`. |
| Core | `engine/core/Cargo.toml`, `engine/core/src/` | Publishable `flektor-core` owns expressions, application validation and planning, the extension seam, and host-free kernel interpretation. |
| Runtime | `engine/runtime/Cargo.toml`, `engine/runtime/src/` | Publishable `flektor-runtime` owns deterministic execution, adapters, composition, and durable coordination. |
| Plugin hosting and management | `hosting/src/plugin_{runtime,host,manager}/` | Private Host modules provide invocation dispatch, sidecar/Wasm hosting, and package verification and installation; they are not separate facade packages. |
| Host composition | `hosting/Cargo.toml`, `hosting/src/` | Publishable `flektor-host` owns Host lifecycle, transport, PostgreSQL storage, S3 archive integration, plugin hosting, and runtime composition; it does not own connector contracts. |
| Host support | `hosting/src/support/` | Host-owned capability bindings, external execution contracts, admin audit, and shared Host/provider coordination. |
| Provider testkit | `hosting/testkit/Cargo.toml`, `hosting/testkit/src/` | Private `flektor-hosting-testkit` package for deterministic provider fault fixtures; providers use it as a dev dependency. |
| Engine transport | `transport/proto/`, `hosting/src/transport_impl/`, `hosting/proto/` | `transport/proto/` contains protobuf source contracts; `flektor-host` owns generated bindings, worker streams, and remote port bridges. There is no `flektor-transport` package. |
| Linux plugin sandbox | `plugins/api/src/sandbox_linux.rs` | The private `sandbox-linux` feature in `flektor-plugin-sdk` owns the Linux enforcement module. |
| Connectors | `connectors/<id>/Cargo.toml` | Individual Cargo packages; external-I/O providers are separate packages under `connectors/<id>/provider`. |
| Code | `hosting/src/code/` | `flektor-host` owns durable Code hosting and runtime support; the Rust SDK reexports its curated Code surface. |
| Host CLI | `apps/cli/Cargo.toml`, `src/bin/` | Private `flektor-cli` package; it composes the SDK and first-party providers. |
| Loopback Host | `apps/loopback/Cargo.toml`, `src/bin/` | Private `flektor-app-loopback` package; the engine Host binary source is under `src/bin/`. |
| Managed process launcher | `apps/process-launcher/Cargo.toml`, `src/` | Private `flektor-app-process-launcher` package; loads the adjacent universal loopback bridge and owns process-mode FFI loading. |
| Benchmarks and service test harnesses | `apps/benchmarks/`, `apps/tests/{cluster-tests,runtime-loom-tests}/` | Benchmarks and each service test harness have private workspace manifests. |
| PostgreSQL storage | `hosting/src/storage_postgres_implementation/`, `hosting/src/migrations/`, `hosting/tests/postgres/` | Host-owned PostgreSQL implementation, migrations, and integration tests. PostgreSQL is the only durable execution backend in Flektor. |
| Playground | `apps/playground/Cargo.toml`, `src/main.rs` | Private `flektor-app-playground` package for education and cross-layer conformance. |
| TypeScript SDK | `sdk/typescript/` | TypeScript client and local Host bootstrap; workflow semantics remain owned by Rust. |

Core, Runtime, Host, Contracts, and Plugin SDK compile as ordinary Cargo dependencies. SDK feature
profiles select owner-package capabilities; connector and infrastructure implementations remain
separate private packages and are not copied into the SDK. Package manifests and
`sdk/rust/src/lib.rs` remain authoritative when this map and the tree diverge.

The following checks compile each owner library; they do not run its tests. Availability from a
registry is a release question and is not established by a workspace manifest.

| Package | Allowed owner dependencies | Boundary example | Smallest library check |
| --- | --- | --- | --- |
| `flektor-plugin-sdk` | None of the other five owners | No engine implementation dependency | `./scripts/check.sh fast flektor-plugin-sdk` |
| `flektor-contracts` | Plugin SDK | No Runtime or Host dependency | `./scripts/check.sh fast flektor-contracts` |
| `flektor-core` | Contracts | No connector or Host implementation dependency | `./scripts/check.sh fast flektor-core` |
| `flektor-runtime` | Core, Contracts, Plugin SDK | No Host or concrete connector dependency | `./scripts/check.sh fast flektor-runtime` |
| `flektor-host` | Runtime, Core, Contracts, Plugin SDK | No connector contracts owned by Host | `./scripts/check.sh fast flektor-host` |
| `flektor-sdk` | Host, Runtime, Core, Contracts, Plugin SDK | No lower layer depends on the SDK facade | `./scripts/check.sh fast flektor-sdk` |

### Finding an owner

| Task | Primary owner and source | Test entry point |
| --- | --- | --- |
| Graph readiness | `flektor-core`: [`application/plan`](engine/core/src/application/plan/mod.rs) | [`readiness.rs`](engine/core/src/application/plan/readiness.rs) compares incremental readiness with a graph oracle. |
| PostgreSQL execution writes | `flektor-host`: [`storage_postgres_implementation`](hosting/src/storage_postgres_implementation/) | [`hosting/tests/postgres.rs`](hosting/tests/postgres.rs) and its `postgres/` suite. |
| Plugin secret permission decision | `flektor-host`: [`supervisor/authorization.rs`](hosting/src/plugin_host/supervisor/authorization.rs) | [`supervisor/tests.rs`](hosting/src/plugin_host/supervisor/tests.rs) checks token, handle, and permission requirements. |
| Public Rust SDK export | `flektor-sdk`: [`src/lib.rs`](sdk/rust/src/lib.rs) | [`public_surface.rs`](sdk/rust/tests/public_surface.rs) and the public API baselines. |

### Execution path

The package arrows above describe compile-time dependencies. A managed execution crosses these
owners at runtime in the other direction when an injected port calls an implementation:

```text
Application -> SDK session -> Host control -> Runtime execution
                                             |-> Core planner
                                             |-> Contracts execution-store port -> Host adapter
```

[`Flektor::run`](sdk/rust/src/client/session.rs) starts an execution and waits for its result.
Host [`dispatch_start_execution`](hosting/src/embedded_host/control/execution.rs) verifies the
identity and scope, resolves the registered workflow, and starts it. Runtime coordinates execution;
its [`reduce`](engine/runtime/src/transition.rs) applies a completion transition with the Core
planner. Persistence goes through the [`ExecutionStore` port](engine/host-api/src/ports/execution/store.rs),
which the Host can implement with PostgreSQL. The call to a Host-provided adapter is runtime
injection through the contract; it does not introduce a Runtime dependency on Host.

## Crate responsibilities

### Core

- `engine/host-api/src/domain/` in `flektor-contracts` owns workflow documents and graphs,
  execution identity and state, durable primitives, policies, schemas, canonicalization, error
  codes, and terminal semantics. Rules that must hold regardless of runtime or transport belong
  here.
- `engine/core/src/expressions/` in `flektor-core` owns deterministic expression parsing, planning,
  reference discovery, and evaluation. It depends on contract types; authoring and runtime behavior
  that applies expressions to workflows stays in Core and Runtime.
- `flektor-contracts` is the canonical owner of domain and port source types; adapters use it
  internally, and the SDK consumes the same package. Its manifest remains under the historical
  `engine/host-api` path. The JSON Schema profile is owned by `flektor-plugin-sdk` and reexported by
  the contracts crate for workflow validation and providers.
- `engine/host-api/src/` in `flektor-contracts` owns ports for persistence, queues,
  state, artifacts, schemas, secrets, identity, authorization, placement, workers, and runtime
  integration.
  Its opt-in `http-egress` feature also owns the bounded DNS-pinned HTTP client shared by Host and
  first-party providers; the optional `reqwest` dependency is confined to that module.
  `ArtifactStorePort` provides default streaming content-digest and verification helpers without
  changing the existing `ArtifactRef` contract.
- `engine/core/src/application/` in `flektor-core` owns authoring conversion, catalogs, validation,
  compilation, planning, readiness, explanation, and built-in operator coordination. It may use
  contracts but does not run infrastructure.
- `flektor-core::kernel` drives the shared application planner and pure node executors for host-free
  interpretation of the versioned kernel profile. It delegates external operations and does not own
  persistence, connectors, or a clock.
- `flektor-runtime` owns deterministic transitions, engine lifecycle, durable routing, scheduling,
  admission, queues, placement, restart/replay coordination, and telemetry integration. It works
  through ports instead of concrete connectors. Durable commits attach artifact content provenance
  to the extensible execution state after reading the published artifact and before snapshot
  publication.
- `flektor-runtime` implements core ports, including local and remote adapters. It may bridge to
  the neutral plugin API but must not depend on a concrete official connector. Its snapshot
  repository adapter validates redacted replay payloads before delegating artifact persistence and
  import conflict policy to a host-injected artifact store.
- `flektor-host` owns the opt-in SQLx adapter under
  `hosting/src/storage_postgres_implementation/`. It implements durable execution and queue ports
  without making Core or Runtime depend on a SQL driver.
  PostgreSQL migrations are forward-only and checksummed; startup does not apply them implicitly.
- The Host's `secret-env` and `secret-file` features provide opt-in local secret adapters. They
  resolve values only through the contracts boundary and expose references and rotation metadata
  without carrying secret values into durable state. Vault, OpenBao, KMS, and similar backends remain
  Host responsibilities (for example through the remote port bridge or a product Host).
- `flektor-runtime` owns runtime adapters and composition. `flektor-host` owns Host lifecycle
  composition and host-side integration support.
- Host-side adapter composition groups ports by responsibility (`PersistenceBundle`, `QueueBundle`,
  `ObservabilityBundle`, and typed runtime ports). A backend may implement multiple families, but
  one family never implies or silently supplies another family's guarantees.
- `flektor-cli` is a private command-line composition root for the ControlService, offline SDK
  authoring validation, stateless local development, local contexts, and explicit PostgreSQL
  migration/status commands. It depends on the SDK and first-party provider packages; it does not
  open an execution database for ordinary local diagnostics.

Core crates must not depend on SQLx, Reqwest, Polars, Wasmtime, Tonic, Axum, or official connector
packages. The architecture check enforces the current boundary.

### Plugin system and connectors

- The plugin API (`plugins/api`, package `flektor-plugin-sdk`, also public as
  `flektor_sdk::plugins::api`) is the transport-neutral connector contract. It owns neutral JSON
  aliases and digest helpers and does not depend on engine implementation modules. The SDK
  reexports this package while preserving the public module path; other workspace packages depend
  on the Plugin SDK package instead of the SDK facade.
- `hosting/src/plugin_runtime/` coordinates plugin invocation independently of a concrete
  transport. `hosting/src/plugin_host/` provides generic process/gRPC and Wasm hosting, while
  `hosting/src/plugin_manager/` verifies, fingerprints, installs, and manages plugin packages.
- `connectors/*` owns neutral connector identity, schemas,
  validation, limits, typed request and response contracts, and capability requirements. They may
  use the generic plugin host for a sidecar, but they may not depend on another connector or a core
  implementation crate. External providers own external clients, sidecars, secret resolution,
  egress, provider lifecycle, and readiness. Pure deterministic providers (`data-validation`,
  `decision-table`, and `reconcile`) live in the connector crate.
  External-I/O provider packages are co-located under `connectors/<id>/provider`.
  The deterministic Data Validation, Decision Table, and Reconcile handlers stay in their connector
  crates; their private `provider/` packages only build the generic sidecar wrappers declared in the
  release catalog.
  Providers depend directly on `flektor-plugin-sdk`; HTTP/S3 may also use `flektor-contracts` for
  shared egress contracts and sidecars may use the `flektor-host` plugin-host feature. A sidecar may
  also serve the capabilities its own package requires, with the `flektor-host` protocol feature, as
  HTTP does. The Host still authorizes and pins each destination, prefers a provider of the
  application, and does not use the provider of an isolated sidecar. The Shell
  provider uses the Plugin SDK's private `sandbox-linux` feature for shared Linux cgroup-v2 process
  limits.
  The system connector packages are `flektor-shell`, `flektor-docker`, `flektor-kubernetes`,
  `flektor-ssh`, and `flektor-s3`. Provider areas own external I/O and bounded capture. Connector code
  validates inputs and delegates through the neutral host capability boundary. They do not add
  provider SDKs or move credentials into the engine.
  The `data-validation` connector depends on the neutral Plugin SDK and uses its JSON Schema
  profile directly. The Host API exposes that profile to domain workflow validation.
  Activity hermeticity is carried from authoring into durable node and invocation state. In-process
  operators use the host-injected `egress` connector port; sidecars receive the posture and opaque
  policy bytes through host capability callbacks. The host composition layer, not Flektor core,
  resolves tenant governance and may be implemented by any backend. Provider adapters, endpoint
  authorization, and credentials remain outside the engine.

### Hosts, protocols, and SDKs

- `flektor-host` owns protobuf generation and the engine service boundary. The private
  `flektor-app-loopback` package exposes `flektor-engine-host`; its binary source lives under
  `apps/loopback/src/bin`. `flektor-app-benchmarks` owns benchmark binaries under
  `apps/benchmarks/benches`.
- `hosting/src/support/host_support/` is owned by `flektor-host`. It contains operational support
  shared by hosts, including capability bridge coordination for
  secret handles, schema digests, retry, and bounded provider startup. Provider tests use the
  separate `flektor-hosting-testkit` package; provider and infrastructure packages do not depend on
  the Host composition root.
- First-party provider adapters live under each connector's `provider/` package as
  private `publish = false` crates. The HTTP and S3 providers implement their capabilities with
  generic HTTP and an in-crate SigV4-compatible
  client respectively. Core and the plugin API must not depend on providers, and a connector's
  neutral package must not depend on its provider package.
- `flektor-sdk` is the supported public Rust entry point for authoring, replay, Host/Worker
  lifecycle, and optional integrations. Host contracts are owned by `flektor-contracts`, and the
  plugin API is reexported from `flektor-plugin-sdk` as `flektor_sdk::plugins::api`; Graph is
  available by default, and Code is compiled when the `code`
  feature is enabled.
  `Flektor::create(scope)` starts a stateless local session; `Flektor::builder(scope)` configures
  managed startup. Low-level runtime builders and servers remain implementation details.
- `flektor-cli` composes `flektorctl dev` with a stateless local runtime worker and loopback
  gRPC/HTTP control endpoints. Durable Host execution uses the PostgreSQL adapter when explicitly
  configured. The CLI remains a headless development host, not a product UI host.
- The portable Code VM lives in `hosting/src/code/shared_core`. The private kernel Wasm binding
  lives in `engine/core/src/kernel/wasm_binding.rs`; the unpublished Code C ABI was removed before
  1.0.
- `sdk/typescript` is the TypeScript SDK package. It exposes local Host creation and a remote
  client while Rust remains the owner of workflow semantics. The local Host bootstrap downloads a
  target-specific native library and verifies its release manifest. Supported targets and runners
  are recorded in `sdk/metadata/inventory/native-host-support.json`.
- The workspace package at `sdk/rust` owns the publishable `flektor-sdk` facade. Runtime, plugin
  hosting, protocol, Core, and selected local support remain in their owning packages and are
  selected through SDK features; `flektor-contracts` and `flektor-plugin-sdk` are separate
  publishable contracts. External connector and infrastructure implementation sources stay out of the base SDK
  package. `apps/playground` is the private conformance and educational composition root; domain or
  reusable runtime behavior does not belong there.

The durable workflow registry is owned and implemented in `flektor-runtime`.
Its records are persisted through the host-injected `ExecutionStore` port, so the engine does not
select a database or provider. Graph registrations contain a Graph document. Extension
registrations contain only an owner key and opaque artifact bytes; the owning module validates and
interprets those bytes. Both share the scope, workflow ID, version, tag, and digest conflict rules.
The registry cache is an optimization only: the durable store remains the source of truth for
selector-based lookups and restart recovery.

Application event catalogs are owned by `flektor-contracts` and attached to graph documents as
immutable registration snapshots. `flektor-core` validates bindings during authoring and
registration, while `flektor-runtime` asks the host-injected `ExecutionStore` to validate each
untrusted ingress payload before durable persistence or wake scheduling. A source binding carries
the catalog digest it targets; the source adapter propagates that claim through the
neutral ingress request. Rust computes the catalog digest and keeps it in the artifact identity,
so an execution replays against the same schema snapshot. SDKs only construct `eventCatalog` and
`WAIT_EVENT` declarations; they do not implement payload validation or event delivery.

Terminal Graph `defers` use the same registry and durable start boundary. After a terminal
transition, `flektor-runtime` records a receipt in the parent snapshot before resolving the pinned
child version, then starts the child through the idempotent execution path. Receipt commits are
compare-and-set protected and replay-safe; the child receives a materialized terminal context,
while the parent outcome remains immutable. The domain owns outcome selection, identity, and
depth/fan-out limits, and the runtime owns receipt persistence and scheduling. An extension
artifact is never projected into a Graph document.

The generic extension seam is defined in `engine/core/src/engine_api/`; it carries an owner key, opaque
artifact, and an activation context containing the common lease/fence, replay commands,
notifications, and owner-opaque state. The persisted neutral command journal belongs to
`flektor-contracts::domain::extension` because it is part of `ExecutionView`; the seam reexports
its command types and carries append-only patches without importing Code formats. The journal is serialized as
the existing flat arrays and uses shared immutable chunks in memory. Opaque bytes are base64 at the
persisted JSON boundary. Code's boundary history, version decisions, and other Code-owned state
remain opaque to Core. An executor returns a neutral command batch with common commands,
progress/outcome, and updated opaque state. Worker task bytes are serialized directly from borrowed
journal entries, avoiding an intermediate clone of the complete history. Core reexports the VM
protocol from its service adapter for existing engine users. Graph-only Hosts build without Code. A
Host can mount extension registrar/executor pairs before serving, and registration is validated by
a mounted owner without making Core understand its artifact. The Code feature provides this adapter
through `code::host::workflow_extension` and contributes its authoring/context/codec modules and
separate registration route. The durable runtime scheduler pins the owner and artifact digest,
dispatches extension-owned executions through the mounted executor, and commits its neutral command
batch in the shared workflow lifecycle. Graph and Code calls in either direction and Graph defers
to Code resolve through the common catalog; an unavailable owner fails without falling back to
Graph.
The implementation and its tested limits are documented in
[`docs/features/31-code-extension.md`](docs/features/31-code-extension.md).

### Protocol host and worker flow

`flektor-engine-host` composes the semantic execution dispatcher, the remote port bridge, worker
placement admission, and the activation broker. Startup waits for port-bridge health with a bounded
timeout before accepting engine traffic. Port-bridge authorization and engine authentication are
separate boundaries and use separate credentials.

The engine service broker owns worker admission, activation delivery, acknowledgements, and stream
flow control. `RemoteExecutionDispatcher` forwards semantic execution calls to the remote execution
service; it must not create a second activation source. Its activation command side consumes the
stream while leaving activation delivery to the broker.

Active-active engine ownership is a host-injected coordination concern. `EngineMembershipPort`
assigns a process-incarnation epoch and leases it with authority time; `flektor-runtime` binds
claims, renewals, releases, and semantic commits to that identity and the durable execution fence.
The in-memory adapter is only a deterministic reference implementation, while
`RemoteEngineMembershipPort` exposes the same contract through the generic port bridge for an
independent backend. The managed loopback Host routes that port only when the caller explicitly
declares `engineMembership`; otherwise it retains the Rust Host's default composition. No database,
scheduler leader, or container-orchestrator state is selected by the core.

Durable worker activation follows the same boundary. `DurableActivationPort` owns the activation
intent, lease, receipt, completion, recovery, semantic-commit marker, and retention state. The
worker broker uses local maps only for connected streams and response waiters; a durable authority
is required in production and is injected by the host. Worker incarnation, stream session,
activation identity, delivery attempt, lease token, and monotonic fence are checked together, so a
reconnected worker can reconcile an in-flight lease while a stale stream cannot complete it. The
TypeScript worker preserves the activation idempotency key across reconnects and exposes it to
handlers; external effects remain at-least-once.

Code workers use the common activation path. The Code extension owns its bounded invocation,
command-batch, boundary-outcome, progress, and typed-error contracts. The Rust Host mounts its
registrar and executor through the generic workflow seam, then commits and replays Code command
batches through the same durable runtime as Graph. Local Host/Worker suites exercise Graph→Graph,
Code→Code, Graph→Code, Code→Graph, and Graph defer→Code in Rust and TypeScript. Remote callback
adapters implement the effects documented in feature 31; this does not claim support for every
durable Code command in each SDK. The shared command contract keeps named
boundaries replayable without repeating external effects and reuses `BlobRef` for payloads above the
inline limit.

The TypeScript `DiscoveredRpcTransport` receives ready transports from its caller, round-robins
unary requests, refreshes after failures, and pins each stream to one selected transport. It does
not retry an operation implicitly and does not turn a network connection into durable ownership.

Engine identity metadata accepts the versioned identity header and bearer authorization metadata.
Those values remain unverified until an `EngineAuthenticator` returns a `VerifiedIdentity`.
Unauthenticated listeners are restricted to loopback; a non-loopback listener must have an
authenticator.

## Module boundaries

Prefer the smallest existing module that owns a rule:

- Model validity, canonical form, version compatibility, and state transitions belong to domain.
- Cross-system capabilities are expressed as contracts before an adapter implements them.
- Validation and planning consume domain types; they do not redefine the document model.
- Runtime code coordinates durable effects through ports and keeps transition logic deterministic.
- Transports translate at their edge and do not leak transport-specific types into core.
- Connectors own provider-specific schemas, limits, clients, and tests.
- Facades re-export or compose behavior; they should not become an alternative implementation
  layer.

Private crates expose `pub` items and hidden `internal` re-export hubs for workspace composition.
They are not externally versioned APIs, but their cross-crate use still makes changes broad. Prefer
changing the owning module over adding another re-export layer.

A crate whose implementation only re-exports another workspace crate is a redundant package facade
and is prohibited. Consumers depend on the canonical owner directly. Modules inside an owner may
re-export that owner's implementation modules to define a coherent API; such a module does not create
another package boundary. A cross-crate re-export must be an intentional public facade or a documented
private contract and appear in the architecture check's allowlist with its reason.

The SDK composes public APIs from the owner packages. It does not receive an exception for importing
private Core symbols; architecture checks enforce that boundary.

Hidden re-export bridges, their consumers, supported replacement routes, and retirement conditions
are tracked in [`docs/architecture/hidden-bridges.md`](docs/architecture/hidden-bridges.md), generated
and checked by `scripts/internal/hidden_bridges.py`.

## Public and internal APIs

The publishable Rust crates are:

- `flektor-contracts`
- `flektor-plugin-sdk`
- `flektor-core`
- `flektor-runtime`
- `flektor-host`
- `flektor-sdk`

Their presence in the workspace does not establish registry availability; see the
[release checklist](docs/releasing/README.md).

Removing or changing a public item, trait requirement, generic bound, feature default, serialized
representation, or documented behavior requires compatibility review. Additive Rust APIs can also
be breaking when they affect exhaustive enums, trait coherence, inference, or default behavior.

All other Rust crates are private implementation packages. Versioned JSON schemas, protobufs, WIT
interfaces, C symbols, generated SDK output, error codes, persisted schemas, and canonical digests
are nevertheless public or operational contracts. See
[docs/features/24-versioning-compatibility-and-contracts.md](docs/features/24-versioning-compatibility-and-contracts.md).

## Domain invariants

The codebase already uses constructors, validation methods, constants, typed identifiers,
canonicalization, schema limits, and state-transition functions. Extend those mechanisms rather
than validating the same rule independently in a transport or adapter.

Changes must preserve, where applicable:

- deterministic replay and canonical hashing;
- idempotency identity and conflict detection;
- fencing and revision checks;
- valid terminal and durable state transitions;
- snapshot, retention, and journal boundaries;
- error classification and stable codes;
- size, depth, node, edge, and combinator limits;
- secret scope, authorization, and redaction behavior.

## Error model

`flektor-contracts` defines `CoreError`, a serialized `FlektorError` envelope, stable `ErrorCode`
values, phases, validation issues, and retryable/terminal/pausable classifications. Crates may add
focused error enums for their own API, but should preserve the underlying structured code and
context.

Use typed errors within Rust layers. Convert to Tonic status, plugin protocol errors, JSON, C status
codes, or strings only at the corresponding boundary. Avoid `String` as a new internal error type
when callers need to branch on the failure.

Port-bridge client errors retain the endpoint and operation at the HTTP boundary so startup and
runtime failures remain diagnosable without changing lower-layer error types.

## Ownership and lifetimes

Values should normally be owned by the layer that persists or queues them and borrowed during
synchronous validation or transformation. Existing `Arc` use represents shared services, immutable
plans, caches, or data crossing asynchronous tasks. Existing boxed futures and trait objects model
port/plugin boundaries.

Do not add `Arc`, `Box`, `Mutex`, cloning, or dynamic dispatch to silence ownership problems. First
decide which component owns the value and how long it must live. Keep borrowed inputs and slices on
hot validation/serialization paths when ownership is unnecessary. Never hold a synchronous lock
across `.await`; preserve lock ordering and cancellation behavior when changing shared state.

## Async and concurrency

Tokio is the native workspace async runtime. Core dependencies enable a small feature set; protocol
hosts enable multithreaded execution and sidecars may use current-thread runtimes. Runtime code uses
the `ExecutionPlatform` port for task spawning and waits; its default implementation is
`TokioPlatform`. Platform-specific behavior stays behind this port and does not introduce runtime
types into Core. Ports commonly use `async-trait`; runtime workers use tasks, channels, deadlines,
and cancellation-aware coordination.

Concurrency changes must account for:

- cancellation and timeout cleanup;
- bounded queues and backpressure;
- stream credits, acknowledgements, and cursor ordering;
- idempotency and fencing under races;
- panic containment at host and FFI boundaries;
- deterministic ordering during replay;
- not blocking a Tokio worker with process, file, or CPU-heavy work.

Long-lived worker activation streams use cancellation rather than the client's default unary
deadline. Disabling that deadline is explicit at the call site and must not disable health,
startup, shutdown, or ordinary RPC bounds. Port-bridge readiness retries are bounded by a startup
deadline and preserve the latest endpoint-aware error.

## Serialization boundaries

- Serde JSON is the main domain and SDK representation; authoring also accepts YAML.
- Field casing, enum tagging, defaults, unknown-field handling, and numeric representation are part
  of compatibility.
- Canonical documents and semantic fingerprints depend on stable normalization and hashing.
- Tonic/Prost implement protobuf service contracts. Field numbers and meanings are permanent once
  released.
- Plugin components use protobuf and WIT/component contracts.
- Shared-core bindings use explicit versioned binary envelopes.
- The Core bridge uses opaque handles, owned byte buffers, status values, and explicit free
  functions; its ownership contract is documented with the bridge implementation.
- Generated TypeScript artifacts are checked against versioned contracts and recorded digests.

Generated files must be regenerated from their source contracts; do not patch generated output to
make a check pass.

## Feature flags

- `flektor-core` owns expression math; contracts have no expression dependency.
- Runtime/contracts expose optional metrics support; runtime also has testing support.
- PostgreSQL is the only durable storage backend; business SQL connectors are separate integrations.
- DataFrame has optional Excel support.
- `flektor-sdk` enables the `authoring` profile by default; `testing` is opt-in. It exposes optional
  protocol, plugin, Host, ingress, storage, and binding features. Connector packages remain separate
  dependencies and are not selected through SDK connector features. The `server` feature enables the
  Host HTTP ingress adapter, which binds a listener only when the caller explicitly requests `bind`.

Default features and feature implications are public behavior for a published crate. Test the
default, no-default, and all-feature configurations before changing SDK feature wiring.

## Testing strategy

- Place focused unit tests in the module being changed.
- Use a crate's `tests/` directory for public surface, boundary, integration, process, or protocol
  behavior.
- Use property tests for state machines, canonicalization, planning, and inputs with combinatorial
  edge cases.
- Use contract fixtures for cross-language serialization.
- Use the root playground for cross-layer scenarios and conformance, not isolated unit behavior.
- FFI tests must cover nulls, ownership/freeing, repeated cleanup, callback panic containment, and
  timeout/cancellation behavior.

The complete validation suite is `./scripts/check.sh`. Restricted sandboxes must permit plugin-host
tests to open loopback sockets and spawn their fixture processes.

## Performance constraints

The principal hot or scale-sensitive areas are workflow validation and schema compilation, graph
diffs, expression planning, scheduling and admission, persistence deltas and replay, canonical
hashing, stream framing/backpressure, plugin verification, Wasm startup, and DataFrame execution.

Flektor publishes no throughput, latency, or deployment-capacity guarantee. Configured limits
are correctness and resource ceilings, not tested service-capacity figures. The checked-in
benchmarks are manual diagnostics without release thresholds; their results do not establish a
production load envelope.

Avoid repeated serialization, eager cloning, intermediate collections, unbounded queues, coarse
locks, and dependency additions on these paths. Preserve existing caches and single-flight behavior.
Rust benchmark binaries remain available as manual diagnostics. Establish a stable workload and
threshold before using their measurements to justify or reject a change.

## Unsafe and FFI

Production unsafe code has three owners: `apps/loopback/src/ffi.rs` (the Core bridge,
`flektor.core-bridge`, loaded in-process by the TypeScript SDK; see
`docs/features/33-native-core-bridge.md`), `apps/process-launcher/src/loader.rs` (the absolute-path
dynamic loader for the process-mode bridge), and `plugins/api/src/sandbox_linux.rs` (Linux
sidecar cgroups and Landlock enforcement). The sandbox module is hidden from the public API of the
Plugin SDK; only the Host and the shell provider use it.
`scripts/internal/check_architecture.py` checks these source owners and the narrow `unsafe_code`
allowances
across production and test sources. Only the standalone Wasm guest allocator fixture is allowlisted
outside those owners with an explicit reason; `plugins/host` itself contains no unsafe code. The
benchmark harness owns one diagnostic counting allocator,
`apps/benchmarks/benches/allocation_count.rs`, declared only behind its off-by-default
`alloc-count` feature; it forwards to the system allocator and never ships in a published binary. The
workspace denies new unsafe use by default. The two ABIs remain separate, versioned contracts, and
neither is a general API for the other. Unsafe changes must document pointer, descriptor, and
allocation invariants, nullability, aliasing, lifetime, panic behavior, and which side frees memory.
Keep Rust exports, the C header, ABI identifiers, and downstream bindings aligned.
