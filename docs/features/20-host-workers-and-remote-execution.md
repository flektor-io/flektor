<a id="host-workers-y-ejecución-remota"></a>
# Host, workers, and remote execution

<a id="resumen"></a>
## Summary

The host composes the engine and ports; remote workers receive durable activations. Core does not
choose a database, leader, or orchestrator. `EngineMembershipPort` provides epoch/lease;
`DurableActivationPort` provides intent, lease, receipt, completion, recovery, and fencing.

The shared public facade returns a session from `create(HostOptions)` or `connect(Connection)`. A
managed session starts the local Rust engine and owns the Host and its bridges; a remote session
owns only its client. Rust builders, servers, and providers remain internal implementations of the
SDK and workspace hosts.

The TypeScript SDK exposes a neutral, versioned `hostProfile` selection in `hostConfig` and projects
it into shared configuration. The Rust SDK selects a profile through explicit `HostComposition` and
validates any neutral selection against that composition. Selecting a profile does not install a
database, queue, or control provider. The loopback Host fails startup when required providers have
not been composed and passed preflight.

The opt-in Rust component bootstrap is separate from host profiles. When `plugin-host` and
`plugin-manager` are selected, `FlektorBuilder` activates the exact native packages from the
project lock before it constructs the Host. The sidecar supervisor is a Host lifecycle resource;
shutdown drains and stops only processes owned by that Host. This does not install packages in the
default composition or change remote worker activation semantics.

The native bridge that the TypeScript SDK loads activates a component project in the same way. The
runtime resolves the external service of an activated package when the Host provides all the
capabilities that the package declares; otherwise startup fails with `CAPABILITY_UNAVAILABLE` and
names the package. The bridge provides the HTTP capabilities. A Rust Host registers its own provider
with `HostComposition::provide_capability`.

## SDK embedding model

The Rust engine is the normative implementation. Rust callers can compose engine components directly
in one process. The public Rust `Flektor::create` session serves its Host in memory by default
(`SessionTransport::InMemory`): the SDK's Connect-JSON control client hands each request to the
Host's router in the same process, which reaches the same gRPC services, bearer-token check, scope
credentials, and limits as the listeners, without binding a socket. Requests and responses are still
serialized, so it is not a zero-copy path. `FlektorBuilder::transport(SessionTransport::Loopback)`
binds the authenticated loopback engine and control listeners instead, for external workers, tools,
or `Flektor::connect` from another session; without them the session's `endpoint`, `token`, and
`connection` return `None`. Process isolation and the TypeScript SDK's native bridge always connect
through loopback listeners.

The TypeScript SDK carries a schema-3 manifest for the single `runtime` profile; SDK packages do not
contain Core libraries. Local create verifies that the component project declares `runtime`, selects
the process target, downloads its HTTPS release archive, verifies archive and library hashes plus
runtime identity, and atomically caches the library before loading it. The 1.0 bootstrap rejects
`graph` and `code`. An offline create needs the cached runtime. An HTTPS
mirror or prepared local asset directory uses the same verification. Imports and remote connect do
not contact runtime distribution. The runtime's source revision must match its own provenance, but
need not equal the SDK revision when the manifest declares the runtime compatible. See
[bridge distribution](33-native-core-bridge.md#distribución-y-matriz-de-targets).

The bridge shares address space and process failure with its consumer. ABI calls contain Rust panics,
but the bridge does not provide process isolation from memory-safety faults or native-library
failures. Managed creation requires a packaged native library for the exact OS, architecture, and
supported libc. Browser, Wasm-only, and sandboxed environments that prohibit native libraries,
process-local listeners, or loopback sockets must use a separately reachable Host where the SDK is
available. The Code Wasm bindings provide Code authoring and VM execution only; they do not embed
the full durable engine. Source evidence: `sdk/rust/src/client/session.rs`, `sdk/rust/src/host/`,
`hosting/src/transport_impl/connect_json.rs`, `apps/loopback/src/ffi.rs`, and
`docs/features/33-native-core-bridge.md`.

The Rust SDK bounds decoded unary responses for results, snapshots, control calls, and stream-open
errors with one reader. `HostOptions.response_max_bytes` defaults to 8 MiB and accepts 1–64 MiB;
`HostOptions.error_response_max_bytes` defaults to 64 KiB and accepts 4–256 KiB. Remote
`Flektor::connect` uses those defaults because it has no `HostOptions`. Bodies over the normal
limit return the existing `RESPONSE_TOO_LARGE` SDK error; oversized error bodies preserve HTTP
status and redacted diagnostics with a truncation marker. Event streams allow long-lived delivery
with a 1 MiB maximum per SSE frame. See [cancellation and backpressure](14-scheduling-and-concurrent-execution.md#timeouts-deadlines-cancelación-y-backpressure).

<a id="ejecución-remota-de-nodos-de-un-grafo"></a>
## Remote execution of graph nodes

Authoring nodes keep `dispatch.mode: "local"` by default. A node can declare
`dispatch.mode: "remote"` and a list of `capabilities`; the runtime first resolves its inputs and
creates a durable `graph-node-v1` activation. The payload contains workflow, execution, run, and
node identity, digests, the `operation`, concrete input, and `attempt`. The worker does not receive
the graph or journal.

The host selects workers through `PlacementPort`/admission, capabilities, queues, and slots. A
worker runs one operation and returns `output` or a structured error with the activation, attempt,
and fence. The host validates those values, persists the completion, and only then continues the
graph. Lost activations are recovered through `DurableActivationPort`; duplicate completions or
stale fences do not advance execution.

`availableSlots` is the worker's current count of free execution slots in `Hello`, heartbeats, and
flow-control updates. The server treats updates as absolute worker snapshots and does not subtract
the worker's active set again. It still accounts for activations it has sent but has not yet seen
completed, and clamps a snapshot to the configured capacity minus those server-side reservations.
This prevents a snapshot sent before an activation arrived from restoring stale credit. A reconnect
manifest identifies active leases and does not consume the reported free-slot count a second time.

Rust consumers implement the public activation contract through
`flektor_sdk::adapters::activation`. Its required methods cover enqueue, claims, reconciliation,
receipt acceptance, lease renewal, completion, cancellation, release, expiry recovery, semantic
commit, and terminal retention. Implementations declare only the guarantees they actually support;
locality does not imply shared authority or durable reopen. The volatile
`flektor_sdk::testing::adapters::ReferenceActivationAuthority` deliberately omits the durable-reopen
capability and is available only with the SDK `testing` feature.

Rust and TypeScript workers process Graph tasks, generic operations, and Code callbacks through the same
`/flektor.engine.v1.EngineService/WorkerActivation`. `Hello` announces identity and manifests;
receipts and completions preserve activation, session, lease token, and fence. Heartbeats report
active leases, slots, and draining; `drain` stops accepting work and `close` cancels handlers
and closes the stream. Rust composes the broker and Code registry inside the Host and exposes the typed
`flektor_sdk::worker::ActivationWorker` client with the `protocol` feature. Its explicit endpoint
must address the engine gRPC listener; `app.activations.connection` describes the session's
Connect endpoint. The client owns one bidirectional stream and one pending outbound frame.
The consumer owns processing, heartbeats, token renewal, and reconnect manifests. Errors preserve
the envelope/context from the common
contract described in [10](10-errors-failures-and-classification.md).

TypeScript exposes `Worker` (implemented by `GraphNodeWorker`) over `ProtocolWorker`: the
application configures only the endpoint, credentials, identity, capabilities, slots, and operation
handlers. The `flektor-tests` smoke test uses a durable Rust host and three worker processes, and
remotely runs `FLEKTOR.HTTP:REQUEST` followed by `core.mapping`. An N-host/M-worker topology does not
require Flektor to know about EKS: each process sees only endpoints, durable storage,
placement/membership, identity, and capabilities. PostgreSQL is the only durable authority; a multi-host topology requires a shared PostgreSQL
authority and durable activation store.

`flektor-api` is not part of this initial composition. It can later integrate the same contract as
another host/worker composition without introducing Kubernetes dependencies.

<a id="flujo-y-seguridad"></a>
## Flow and security

The broker admits workers, delivers activations, receives acknowledgements/completions, and applies
flow control. An activation binds worker incarnation, stream session, attempt, lease token, and
fence, so a stale stream must not complete work. `RemotePortBridgeConfig`/`RemotePortBundle` map
ports to remote transport; host startup waits for bridge health with a timeout before serving. In a
managed loopback Host, `engineMembership` crosses the bridge only when explicitly declared in
`adapters`; otherwise, the Host keeps the default Rust behavior without remote membership
coordination.

An adapter that does not store workflow state works on its own. `RemoteAuxiliaryPort` lists them:
the log, metrics and runtime event sinks, the decision trace, secrets, configuration, cache, locks,
circuit breakers, human tasks, artifacts, blobs, and the schema and asset resolvers. When a
configuration declares only these, the Host uses them and keeps its own persistence and queues, in
memory or PostgreSQL (`RuntimeBuilder::with_remote_auxiliary_ports`). The execution store, the state
store and the queues commit together, so declaring one of them, or a port that depends on them,
still requires the whole durable set.

With the opt-in Rust `protocol` surface, `PortBridgeRouter` composes up to 32 authenticated
PortBridge transports by explicit port ownership. Each request goes whole to one service, and
declared atomic groups cannot span services. Its descriptor declares provider identity, an optional
verified artifact target, contract/schema versions, ports, atomic groups, capabilities, positive
limits, and provider dependencies; readiness rejects a target mismatch and construction rejects
missing providers and dependency cycles, and Host readiness verifies
those values against that service's own capability response and exposes only confirmed declarations.
The Rust managed Host can derive descriptors for project-declared remote endpoints after checking
their advertised provider identity, authority families, contract/schema versions, and ports.
Each router health check or capability negotiation shares a five-second total deadline across all
services by default, configurable through `PortBridgeRouter::with_preflight_timeout`; health reports
`timeout` and capability negotiation returns a bounded error when its deadline expires. The Host lifecycle closes client
transports after drain within its shutdown deadline and never terminates remote services. Its full
bridge health/capability validation has a separate configurable five-second deadline by default, so
a stalled transport cannot block startup indefinitely. The owner is
`engine/runtime/src/adapters/remote/router.rs`; focused routing and fail-closed readiness tests are in the
same module, with project endpoint composition in `sdk/rust/src/client/builder.rs`. The current
Rust Host does not launch local backend packages or compose local in-process ports with remote
services.

Durable control receipts use scoped identity, fingerprints, and fenced claims. For `Pause`, `Resume`,
`WakeWait`, `Cancel`, `Terminate`, `RerunFrom`, `ResumeSaga`, `ResumeFromBreakpoint`, and human-task
actions that produce a durable transition, the claim and receipt template travel in
`TransitionDelta` through `executionStore.commit`. The
`executionStore.control_receipts.atomic_journal_commit.v1` capability requires the service to
commit the receipt, transition, and journal atomically. If the Host receives an error after commit,
it queries the receipt and recovers the same response. When a transition advances the revision, the
Host requires receipt metadata with that revision and application time. The reference store tests
fencing and post-commit failure, and its retention limit removes completed receipts without
affecting active claims. Waiters keep no state outside their future, and an error from an action
without a transition releases the claim for immediate retry. Control receipts expose the verified
caller principal as their actor; when the Host uses a static bearer credential, it records the
stable digest-based service subject rather than the credential.
The PostgreSQL adapter commits a scoped control receipt, transition, and journal through its durable
execution authority. Service-backed conformance is in
`hosting/tests/postgres/postgres_conformance.rs` and the external consumer suites;
those checks require a running PostgreSQL service. The router's in-memory fixtures verify protocol
identity and fail-closed behavior, not PostgreSQL crash recovery.


`PostgresStorage` implements the scoped control-receipt contract. Its service-backed tests cover
scope isolation, a single concurrent owner, fencing on reclaim, recovery after reopening, stale-fence
rollback, and retention. The PostgreSQL integration suite requires Docker and
`FLEKTOR_TEST_SERVICES=1`; skipped service tests do not establish these guarantees.

`flektor-host-support` adds private CDC/ETL coordination and durable service sessions: monotonic
positions, checkpoints, fencing, journal, and limits. It is host support, not a workflow API or a
production-ready backend.

`CapabilityBridge::register` rejects duplicate capabilities; retries are eligible only when the
context contains a stable idempotency key, which is passed unchanged on both attempts. Cancellation
also discards an invocation already running in the provider. In durable CDC control, the candidate
transition is persisted through CAS before updating the in-memory snapshot, journal, and leases; an
epoch that exhausts `i64` fails with `LEASE_EPOCH_EXHAUSTED`. Evidence: unit tests in
`hosting/src/support/host_support/capability_bridge.rs`,
`hosting/src/support/host_support/data_plane/cdc/{consumer,lease}.rs`.

The optional `flektor.audit.append.v1` capability receives tenant, actor, execution reference, and
node from the trusted context that Core derives from the persisted scope, principal, and execution.
The binding fixes the producer and attribute schema; workflow fields cannot replace Host identity.
The `flektor.audit.query.v1` read requires an injected `AuditReadAuthorizationPort` and is also
limited to the context tenant. No providers are installed by default, and no read endpoint is added
to `ControlService`. Public contracts and the PostgreSQL adapter are detailed in the
[audit fiche](32-append-only-business-audit.md).

External non-Rust providers use `flektor.capability.v1` (`Describe`, `Health`, `Invoke`) with a
catalog, descriptor/schema digests, deadline/cancellation/idempotency context, structured errors,
and opaque secret handles. `flektor.port_bridge.v1` remains responsible for transporting generic
ports, blobs, and credit-controlled streams; it is not the semantic capability catalog.

The Rust SDK's `runtime` profile enables the generic Host lifecycle, authenticated protocol, bounded
egress, and component manager without selecting provider packages or test adapters. The default
`authoring` profile is Host-free at the session API; `client` enables authenticated remote sessions.
Low-level Cargo features for `protocol`, `egress`, `plugin-manager`, environment/file secrets,
`postgres`, and `host-support` remain independently selectable for workspace compositions. The
standalone `flektor-host` package follows the same separation, with PostgreSQL durability opt-in.

The installable `flektor-data-plane` package keeps this boundary explicit: its `QUALITY`, `LOAD`,
and `CDC_WINDOW` nodes invoke only versioned `flektor.data_plane.*.v1` capabilities.
`flektor-host-support::data_plane::capability` translates JSON into typed requests, which the host
connects to `EtlCoordinator`, `CdcStateCoordinator`, artifacts, the ledger, and providers. `LOAD` is
the visible commit node; the CDC checkpoint must advance only after `committed` or
`already_committed`. Profiles and durable authority remain the host's responsibility.

All host-injected connectors use this same boundary. Reference providers live in
`connectors/http/provider` and `connectors/s3/provider`:
HTTP/GraphQL use generic Reqwest, while S3 signs SigV4 in that crate. The host injects command,
image, and policy profiles; resource grants, egress, templates, Kafka clients, object stores,
repositories, and key resolution. Exact declarations are prevalidated before I/O and include the
SHA-256 digests of request/response schemas; an unversioned capability or schema mismatch is
rejected without running the connector. HTTP and GraphQL use their own schemas
(`flektor.http.request.v1`, `flektor.http.graphql.v1`); S3 uses `flektor.s3.transfer.v1`. The Wasm
network ID is the same `flektor.http.request.v1`. First-party adapters live in
`connectors/http/provider` and `connectors/s3/provider`; `flektor-host-support::capability_bridge`
authorizes, validates digests, retries with the idempotency key, and waits for health within a
deadline. Shell, Docker, and Kubernetes do not run their backends from the neutral package.

`flektorctl` provides `local` and `grpc` contexts and sends controls through `ControlService`.
Startup commands without a remote endpoint/context start the `__local-host` helper; the local
context can set its data directory. The remote host remains bridge-first, with authentication and a
bounded health check; explicitly remote commands without an endpoint use `127.0.0.1:50051`.

ControlService's additive `QueryExecutions` and `CountExecutions` methods use the optional live
visibility query provider. Requests carry an explicit namespace/environment scope; the provider
partitions reads by the derived index, validates declared attribute filters, defaults pages to 50
and caps them at 200, caps counts at 10,000, and returns a typed unavailable error when it is absent
or disabled. Signed cursors are bound to scope, filters, order and schema revision and expire after
15 minutes. The Rust and TypeScript SDKs
expose these operations as `executions.search` and `executions.count`; `search` avoids changing the
existing messaging meaning of `executions.query`. Order DTOs serialize keys as `startedAt` and
`updatedAt`, and directions as `ascending` and `descending`, matching the shared facade contract.
The ControlService requires `WorkflowRead` authorization for each requested scope and applies
bounded per-principal query-rate, page-size, and filter-term quotas. See the
visibility API record.

The native bridge remains an internal ABI v2 that starts a Host bound to `127.0.0.1` and returns a
bearer token for the authenticated local socket. `start` and `stop` are blocking lifecycle calls;
SDKs run them outside their event loops. Rust lifecycle tests use a doc-hidden safe wrapper over
the same C exports, while pointer-level cases stay inside the FFI owner.

The TypeScript generic Host starts its local Connect PortBridge from `@flektor-io/client`; its
production root import does not eagerly load NestJS or the native bridge, and its eager bundle graph
is checked for those imports. NestJS remains an optional adapter over the same service contract and
preserves `registerFlektorPortBridge` at its public subpath. The SDK-owned Code activation worker
uses the separate gRPC `engineEndpoint` when it differs from the Connect control endpoint; the
option is part of `FlektorConnection` and does not change the wire contract. The client owns the
neutral handler interface and in-memory blob-transfer store; configured authorization, bearer
token, identity metadata, limits, cancellation, and stream credits remain part of the bridge boundary.
Evidence: `sdk/typescript/packages/sdk/src/host.ts`, `packages/client/src/port-bridge-server.ts`,
`packages/nestjs/src/bridge-handler.ts`, the bundle graph check, and peerless ESM/CJS tarball smoke.

TypeScript production adapter composition is owned by the private
`@flektor-io/runtime/adapter-composition` subpath. `Flektor.create` keeps an `AdapterComposition`
for synchronous, idempotent cleanup, while `RustPortAdapters` owns the Rust wire translations and
per-composition delivery state. PostgreSQL is the only durable execution store. The SDK's
`@flektor-io/sdk/testing` entrypoint opens a separate engine-backed Rust test session with volatile
ports and a manual clock; it does not publish another TypeScript runtime or simulator. Evidence:
`sdk/typescript/packages/runtime/src/adapter-composition.ts`,
`sdk/typescript/packages/runtime/src/rust-port-adapters.ts`,
`sdk/typescript/packages/sdk/src/testing.ts`,
`sdk/typescript/packages/sdk/src/host.native.test.ts`, and
`sdk/typescript/scripts/check-architecture.ts`.

Managed startup uses a configurable deadline that defaults to 30 s and ranges from 1 ms to 5 min.
TypeScript exposes `startupTimeoutMs` and `resultReservationMs`; Rust configures these through
`HostOptions` and `result_reservation_ms`. Both reject result-reservation values outside
1000–60000 ms before startup. Cancellation during startup signals the native attempt and waits for
rollback to finish. `Host.close` is idempotent: it first closes the Worker connection, stops the
Host, and then closes SDK-created bridges. In TypeScript, the `AbortSignal` from `Flektor.create`
remains active during Worker negotiation, and rollback closes the native listener if cancellation
happens in that phase. The TypeScript SDK runs synchronous FFI outside the event loop and keeps the
bridge responsive during startup and shutdown.

The Rust SDK exposes `Flektor::builder` with `HostComposition::stateless` or
`HostComposition::durable(AdapterBundle)`. `Flektor::create` uses the stateless default, and
`Flektor::connect(FlektorConnection)` returns the same session type for an existing endpoint. The
session owns the internal Host and Worker when managed and exposes borrowed families for workflow,
execution, event, activation, plugin, and diagnostic operations. The Host does not install the HTTP
business connector when neither `connectorProfile` nor a connector name selects it. In TypeScript,
`connectors: ['http']` selects a connector that ships inside the native Host, which completes its
pins and digests. With a connector profile, the caller installs
the pinned packages with `HostComposition::install_connector` and registers each bound provider
with `HostComposition::register_connector_provider`. The Host calls each provider factory once
during the build with a `ConnectorProviderContext` whose `egress_authorizer` applies the configured
egress policy and whose `provider_settings(package_id)` returns the profile's package-scoped
`providerSettings`. The Host does not build first-party providers from those settings: the factory
applies them, for example with `HttpProvider::configured`. A factory error stops the build with the
connector-profile error classification. Settings that no factory reads stop the build with
`HostCompositionError::UnconsumedProviderSettings` (`INVALID_HOST_COMPOSITION`), so a profile
setting is never silently ignored. The registered providers also
serve the packages of a component project, which needs no connector profile. Providers without a
profile or a project with packages are rejected with
`HostCompositionError::ConnectorProvidersWithoutProfile`. The Connect+JSON boundary preserves
control-error classification; for example,
a missing execution remains `not_found`/HTTP 404. `ExecutionHandle.result` consumes an associated
terminal delivery before starting the workflow and does not poll snapshots. A result is consumed
once. In ephemeral mode, execution continues if the client disconnects, and the result, terminal
snapshot, and journal are purged when it completes. `HostOptions` selects PostgreSQL as the only durable backend; directly composing providers or internal
listeners is not a supported public Host entry point. The
public composition implementation lives in `sdk/rust/src/client/builder.rs` and `sdk/rust/src/host/composition.rs`;
focused behavioral evidence is in `sdk/rust/tests/host_composition.rs`. It
requires the `protocol` feature. Stateless mode is process-local and volatile; durable mode requires
complete adapters and rejects a remote PortBridge that carries more than auxiliary ports.

`Worker.start` preserves the typed `RuntimeProfileSelector` (`profileId`, optional revision, and
optional namespace) and `FeatureDecisionSnapshot` when projecting the request to `StartExecution`.
An omitted or zero revision selects the latest revision when admitting the execution; a positive
revision pins the selector. Rust allows the snapshot to be omitted, in which case the Host applies
the canonical empty value; SDKs that materialize it in advance send the same contract.

`ExecutionHandle.events` observes the Host's `WatchExecution` and preserves the execution scope,
including the scope resolved from a `WorkflowRef`. It accepts a cursor, node IDs, and event classes;
projects the versioned `snapshot`, `timeline`, `command`, and `terminal` events; discards repeated
cursors; and requests resumption from the last delivered cursor. The first event is the Host's
snapshot at the cursor the stream starts from, and a Host error ends the stream with its own code.
On a stateless Host that is `HISTORY_NOT_RETAINED`, right after the snapshot (see
[Runtime](16-runtime.md)). TypeScript uses the shared client's
Connect stream; Rust consumes the Host's HTTP Server-Sent Events route. Consumer demand applies
backpressure in each SDK, and cancellation propagates to the transport through `AbortSignal` or by
dropping the Rust stream. HTTP transports retry up to three consecutive opens after an interruption
before returning a stream error; TypeScript reopens from the cursor and queries status to distinguish
a terminal execution from a closed stream. Local Rust and TypeScript fixtures check scope/filters,
authorization, resume cursor, and deduplication; they do not run conformance against an external
service.

`flektorctl execution start` uses the same one-time terminal delivery: it creates the subscription before
`StartExecution` and returns `execution`, `status`, `result`, and `errorMessage`. Use
`flektorctl execution watch` to observe events while an execution is active; after consumption, the terminal
result is unavailable as a snapshot in the ephemeral Host.

Remote SDKs preserve the engine's canonical terminal states: a successful execution reports
`succeeded`. The TypeScript `TestSession` returns the same engine terminal states and trace shape.

Remote connection defaults are shared: `connect` requires an endpoint; a missing idempotency key
is not synthesized; a missing decision snapshot is materialized as the canonical empty snapshot;
and a token is not invented for explicit connections. `start` returns an app with an endpoint,
token, and lifecycle, so the caller connects to the same host without owning storage, pools, secrets,
TLS, egress, or topology. Authentication may be omitted only on a development loopback; non-loopback
listeners require an explicit authenticator.

`flektorctl dev` maintains a single local helper with listeners configured by its flags. With
`--watch <dir>`, it reads `.json`, `.yaml`, and `.yml` workflows, groups changes by path with a 250 ms debounce,
validates offline, and registers only valid documents with that same host. Ctrl-C cancels the watcher
and reaps the process. While it runs, it stores the endpoint and session token in a managed `dev`
context, so another terminal can use `flektorctl --context dev`; it removes that context on exit.

Local composition uses memory and the runtime worker; it does not require the remote port bridge.
`flektorctl dev` and `flektor-server` do not offer `--db`; `--data-dir` selects only the local
context and does not configure the runtime. gRPC and HTTP binds are validated as loopback. Only a
[server profile](21-configuration-and-deployment.md#server-profile) selects storage and other addresses.
`flektorctl dev` is a headless local control plane: it exposes bearer-authenticated gRPC/HTTP
`/control/v1` and does not embed or serve the product UI. The product UI remains outside this
process (the production frontend / `flektor-api`).

The Rust Host builds worker options from `EngineRuntimeConfig::host_default` and accepts
`worker.*` settings through `HostOptions`. Each batch admits at most the lesser of
`worker.receiveBatchSize`, the free admission permits, and the room left under
`worker.maxInFlightActivations`. `worker.concurrency` bounds running activations: each delivery
holds one admission permit, but releases it while a capability that declares `awaitsExternal` is in
progress and reacquires it before continuing. The release applies to sequential execution; a
`for_each` or `batch` node whose inline body runs with `maxConcurrency` above one keeps the permit
for the whole parallel body. Capabilities served by a remote provider over
`flektor.capability.v1` never release the permit, because that protocol does not carry
`awaitsExternal`. `worker.maxInFlightActivations` bounds every admitted
activation, running or suspended; see
[14 — Scheduling and cancellation](14-scheduling-and-concurrent-execution.md). The default batch size is one; the remaining worker ranges, defaults,
startup mutability, cache capacities, CAS policy, and transport limits are listed in
[21 — Configuration and deployment](21-configuration-and-deployment.md#runtime-configuration-registry).
The blocking-operator test in `engine/runtime/src/worker/loop/tests/concurrency.rs` verifies the
configured concurrency and the default serial behavior.

The worker never drops or cancels a receive that is in flight, because consumers take jobs before
they return them: the PostgreSQL job queue leases them, and the Kafka consumer reads a message before
it registers its offset, so a dropped or cancelled receive would strand a lease until it expires or
skip a message for the rest of the consumer session. While a receive waits, the worker only reaps
finished deliveries; the next poll starts when the receive returns, after at most
`worker.idleReceiveWaitMs` for consumers that use the default idle wait. On shutdown the worker
cancels the receive's context, waits up to `worker.shutdownGraceMs` for it, and returns any jobs it
received to the queue. The same test file covers a completion during a waiting receive and a
consumer that, like Kafka, fails a cancelled receive.

The private runtime facade composes `RuntimeConfigProvider`; it is not a public SDK dependency.
Operators submit versioned snapshots through authenticated `ApplyConfig` and can restore one of the
eight retained revisions with `RollbackConfig`. Both operations require `config.apply`, a reason,
an expected revision, a command ID, and required audit. `flektorctl host config apply|status|rollback`
and the Rust and TypeScript SDKs expose the supported typed receipts. Process-scoped cache and CAS keys are
shared by Hosts in the same process, so applying them through one Host changes the behavior used by
the others.

The Code module defines typed workflow payloads and its own codecs in `extensions/code`; the
envelope, handshake, and authenticated Worker lifecycle remain shared. The Rust Host mounts a
`CodeWorkerRegistry` in that runtime, and tests exercise all four Graph/Code combinations with
replay. Shared durable coordination covers journals, timers, state, and workflow calls;
promises/awakeables, attach/output/cancel, and mounting Code callbacks from non-Rust workers remain
incomplete. See [31: Code extension](31-code-extension.md). The TypeScript `ProtocolWorker` and
`GraphNodeWorker` reject stale fences, resume with `reconnectManifest`, and accept cancellation only
when the lease token and fence match. The Rust Host validates the same lease and fence before
committing worker output.

The Rust and TypeScript SDKs also cover advanced observation and control: `info`, execution pages,
status and pending gates, cursor-based timelines, command receipts, event publication, node tests,
replay export, previews, restart/reset operations, and policy evaluation. Their domain types
represent scopes, execution references, snapshots, pages, receipts, decisions, and actions; user
payloads remain JSON-serializable. The Connect-JSON gateway translates these calls to the
authenticated protobuf services on the Rust Host and preserves operation names and error
classifications.

`ControlService` also declares workflow control through signals, snapshot queries, updates, and
result lookup. Before routing, the Host applies bearer authentication, injected authorization, and
bounded admission; a configured policy receives the `embedded-control` service principal. Graph
Query evaluates its declarative handler against the confirmed `ExecutionView` and returns the
revision and redacted result. Signals require durable authority and are rejected without it. For
Graph, the Host uses the durable `ExecutionStore` broker: PostgreSQL stores the receipt and the targeted
event in one transaction, and the broker queues the wake or recovers it if it remains pending. A
repeated idempotency key returns the stored receipt, and the same key with other content is rejected.
The event wakes the declared `WAIT_EVENT` or remains buffered until the wait is registered. A wake that
arrives while its step is still being suspended stays queued until the suspension commits. Code
declares the same Signal names in its versioned manifest; with the extension mounted, PostgreSQL commits
the receipt and stores a recoverable `ExtensionWake`. The next activation receives the
`__flektorMessage` envelope with the name and payload. A Code signal is rejected with a conflict when
the execution has no open activation.

PostgreSQL also stores update receipts and results in `flektor_execution_messages`. An accepted update
is claimed by one caller at a time, and its result commits in the same transaction as the change to the
execution. When another transition commits first, the call fails with a conflict and a retry with the
same key runs the handler against the current snapshot. An accepted update without a claim stops
counting toward the in-flight limits five minutes after its admission. Purging the result or the whole
execution also removes its signal and update receipts.

Rust native sidecars use the explicit `trusted-native` or `isolated` posture and the observable
`prepared` through `stopped`/`failed` lifecycle. The Host owns only local child processes; remote
operator endpoints are not terminated during local shutdown. Platform guarantees and receipt
requirements are documented in [17 — Plugins](17-plugins.md) and the
[plugin trust model](../security/plugin-trust-model.md).

## Host liveness and readiness

`HostReadinessHandle` shares the Host lifecycle and resource health with protocol adapters. Readiness
is true only after `Started` and while no error diagnostic is present. The Host engine `Health` RPC
returns `healthy` or `not_ready`; a not-ready message contains only the bounded reason codes
`lifecycle_built`, `lifecycle_draining`, `lifecycle_shutdown`, `resource_unhealthy`,
`admission_incomplete`, `profile_capability_missing`, `profile_version_incompatible`,
`admission_paused`, and `maintenance`. The Connect-JSON gateway also serves
unauthenticated `GET` and `HEAD` `/livez` and `/readyz` probes when enabled. Liveness stays
successful through draining and fails at
shutdown; readiness fails before start, while draining, after the local worker ended with an error, or when
an unhealthy resource has no profile capability classification. A worker that cannot reach its storage does
not end: it tries again after `worker.deliveryRetryDelayMs`.

`HostOptions.listener.probeEndpoints` defaults to enabled on loopback and disabled on non-loopback
listeners. Enabling it remotely is explicit and still requires the listener's non-loopback
authentication policy. Probe responses use fixed status codes only and do not include resource
names, error text, request bodies, or bearer tokens. The readiness contract, handle, diagnostics,
and bounded reason codes are owned by `engine/host-api/src/host`; the Host lifecycle watch is
constructed in `hosting/src/host/host_state.rs`. `HostProbes` in
`hosting/src/transport_impl/probes.rs`, route and RPC composition in `sdk/rust/src/host/internal.rs`, and
`readiness`, `livez_and_readyz`, and `health_over_grpc_and_connect_json` tests in their owning
modules.

The separate `KafkaEventSource` consumes one configured source topic and binding per adapter
instance. It delegates decoded records through `RuntimeEventSource`, applies bounded receive limits,
honors cancellation/deadlines, and advances Kafka offsets only after durable ingress or quarantine
receipts. A disabled binding pauses its partition and resumes against the active binding revision.
Register `KafkaEventSource::managed_resource` with the Host resource bundle to enable background
polling. Quiesce stops new poll batches while the current durable receipt and offset outcome finish;
shutdown awaits that task under the Host deadline. The same resource runs a bounded quarantine
payload expiry sweep while active. Administrative quarantine reprocessing requires
`ingress.reprocess`, a tenant scope, mandatory audit, and an idempotent command receipt. Ingress
metrics have fixed labels and bounded poison-code values. Provider registration remains explicit;
the production profile does not auto-compose Kafka ingress..

<a id="http-cloudevents-source-ingress"></a>
### HTTP CloudEvents source ingress

The HTTP ingress adapter is opt-in through the `flektor-host` feature `ingress-http` and is
exposed as `flektor_host::ingress_http`. Creating an adapter does not bind a
socket; the Host must configure routes and call `HttpIngressAdapter::bind`. Each route resolves an
active source binding in its configured product scope and principal. The adapter supports
CloudEvents 1.0.2 structured JSON and binary HTTP modes, with bounded body/deadline/rate/concurrency
settings and an optional exact peer-IP allowlist. Non-loopback listeners require bearer
authentication and external TLS termination.

The consumer profile limits context strings to 256 UTF-8 bytes and additional attributes to 32
names of 1–20 lowercase ASCII letters or digits, with an 8 KiB serialized total. Binary headers
are unquoted and percent-decoded once; decoded identity values are preserved without URI
normalization. Structured JSON attributes take precedence over replicated context headers.
`data` and `data_base64` remain bounded by the request-body limit.

The delivery identity is a canonical lowercase `sha256:` digest of length-prefixed scope, binding,
CloudEvent source, and event ID components. A repeated identity with a different event digest is a
conflict. The HTTP `202` or duplicate `200` is returned only after the durable source receipt is
stored. Workflow-trigger retries use the same delivery ID as their durable start idempotency key;
event-wait receipts use the durable event-ingress ledger. Receipt retention follows
`EventDeliveryPolicy::buffer_ttl_ms` (30 seconds by default), so the guarantee is bounded by the
configured retention window. Event-ID and source-position deduplication expire with that window;
the same identity may be admitted again after expiry. Expiring the event receipt does not remove
already-created durable wakes, which remain independently eligible for delivery. Admission uses
semaphores without an in-process wait queue; excess
requests receive a retryable response. Shutdown stops new requests, drains receipts up to its grace,
and cancels remaining work only after the grace expires.

HTTP deliveries use their binding as the partition key. They have no broker position; their scoped
delivery ID is persisted as the event identity instead of reusing a sequence-zero source cursor.
The runtime serializes external deliveries per binding and relies on durable receipts rather than
retaining an in-memory entry for every HTTP event. One listener configuration accepts one route per
scope/binding, so aliases cannot multiply its rate or concurrency allowance.

`RunningHttpIngress` implements `ResourceLifecycle`: register its shared handle with
`HostBuilder::resource` so Host quiesce stops admission and Host shutdown drains the listener. Its
last owner also cancels and aborts a listener that was dropped without explicit shutdown. The public
Host lifecycle test is `hosting/tests/ingress_http_api.rs`; the PostgreSQL response-loss/restart scenarios
are in `apps/playground/tests/http_ingress.rs` and require Docker-backed PostgreSQL.

The adapter is not automatically composed and does not add a connector or pilot-catalog entry.
Owners are `hosting/src/ingress_http.rs`, `engine/runtime/src/source_ingress.rs`, and
`hosting/src/host/product/mod.rs`; the opt-in SDK feature is in `sdk/rust/Cargo.toml`. Focused tests cover
CloudEvents parsing, receipt gating, changed-content conflicts, route state, shutdown, and bounded
HTTP error fixtures..

`HttpIngressAdapter::new_with_profiles` can opt individual paths into the GitHub profile without
changing the existing route configuration shape. Requests must declare
`Content-Type: application/json`. Each GitHub route resolves its `current` and
optional `next` HMAC key at adapter construction; their configured acceptance windows may overlap
for at most 24 hours. It verifies the signature over the unmodified entity body before parsing JSON
or querying the binding registry. The delivery header must be a GUID, the event header must be in
the route allowlist, and an optional JSON Pointer can select an installation ID from a configured
allowlist. All fields of the verified JSON object pass through the existing `EventEnvelope.payload`
`JsonMap`; the Host does not interpret the event schema. The static source, scope, binding,
installation ID when enabled, and delivery GUID form the durable identity. New receipts return 202,
identical redeliveries return 200 with the same receipt, and changed content under the same identity
returns 409. Signature failures share one
401 response; denial, malformed payload, and oversize use bounded 4xx codes. GitHub requests default
to the existing 1 MiB body limit and can use up to 25 MiB; CloudEvents keeps its 10 MiB maximum.
Errors and bounded metrics contain no header values, keys, or body content. The local fixtures are in `hosting/tests/ingress_http_github.rs`; PostgreSQL response-loss/restart
coverage is in `apps/playground/tests/http_ingress.rs`..

Required durable activation authorities and incomplete required capabilities prevent startup or
readiness and expose typed diagnostics. An unbound capability declared by a connector profile is
reported as `missing_service` and appears as `degraded` in `HostDescriptor`; workflows that use an
operation requiring that capability receive an error diagnostic and fail readiness. This warning
does not fail readiness by itself. An explicitly bound provider that fails its startup health check
still fails Host construction, with no silent retry. Profile resolution is in
`sdk/rust/src/host/connector_profile.rs`, Host admission diagnostics are in
`hosting/src/host/state.rs`, and descriptor projection is in
`hosting/src/transport_impl/engine_service/control.rs`. The corresponding evidence is in
`connector_profile_allows_a_subset_of_package_capability_bindings`,
`optional_capability_provider_degrades_readiness_only_for_dependent_workflows`, and
`optional_capability_provider_is_reported_as_degraded`.

`ControlService.GetHostStatus` is a separate authenticated, read-only summary for the same scope as
`GetInfo`. It returns bounded lifecycle, admission, effective configuration fingerprint and safe
error identifiers, worker concurrency, membership epoch, readiness reasons, composed package
identities, and process-scoped configuration paths. Tag and active-use summaries are capped at 256
entries; usage is marked approximate and never includes execution IDs. The Rust and TypeScript SDKs expose it as
`diagnostics.hostStatus` with typed DTOs. Detailed per-key values remain in
`GetEffectiveConfig`; neither response includes secrets or rejected values. The projection has a
250 ms deadline and does not mutate Host state.

`RevokeSession` immediately rejects the selected worker session on new operations and invalidates it
in the activation broker. Revocations expire after 24 hours in the local Host; a configured shared
`HostAdminStorePort` also persists them, while a Host without that authority loses them on restart.
Already claimed executions retain lease and fence recovery. `ApplyEgressPolicy` swaps the current
authorizer atomically: a restrictive policy affects new invocations immediately, while an expansion
requires origin, private-network, and DNS-pinning validation and affects only later invocations.
Restriction is a class I change; expansion is class R because it increases the reachable destination
set. Calls already in flight retain their authorizer snapshot. Both operations require `egress.control`
or `credential.rotate`, as applicable, and required audit; the audit records command metadata but
not session tokens or policy values. The feature is experimental and does not add coordination
between independent Hosts.

The same authenticated service promotes or rolls back workflow tags, disables or enables versions,
and lists a bounded page of versions with tags, status, and approximate active-use counts. Mutations
carry an expected registry revision, command ID, and reason; tag moves require audit persistence and
disabled versions can be re-enabled. Tag changes affect new starts only. A running or recovered
execution uses its pinned version and digest. `flektorctl workflow dev --watch` remains a development
workflow editor; production promotion is an explicit Host Admin operation on a tag.

## Worker deployment registry and new-start rollout

`WorkerHello.deployment` is an optional name; an older worker that omits it registers under
`default`. The private `DeploymentRegistryPort` is implemented by
`PostgresDeploymentRegistry` and observes immutable build manifests, supported workflows,
capabilities, contract digest, and protocol range. A build becomes ready when an active worker
placement reports it. A per-scope and workflow policy pins one build or divides 10,000 basis points
across builds. Selection hashes the policy identity and idempotency key (or execution ID), then
persists the chosen build, policy revision, and bucket in `ExecutionPins` for new starts.

| SDK surface | Projection evidence |
|---|---|
| TypeScript | `WorkerHello`, wire codec, and shared frame fixture in `sdk/typescript/packages/client/src/worker.ts`, `worker-json.ts`, and `protocol-worker.test.ts` |
| Rust | `sdk/rust/src/worker.rs` and `sdk/rust/tests/protocol/grpc.rs::public_rust_worker_stream_announces_deployment_build_and_workflow_identity`; transport tests in `hosting/src/transport_impl/engine_service/worker_client/tests.rs` cover authentication, fences, typed errors, startup deadline, and TLS. |

Remote Graph dispatch carries the durable execution deployment pin through the private activation
seam. The broker requires the registered immutable build, contract digest, capabilities, workflows,
and protocol range to match the worker handshake. PostgreSQL checks the current build state and
worker-to-Host membership under row locks when it claims a lease: a draining build receives no new
activation, while expired assigned work can be reclaimed by an exact replacement. Without a
compatible worker, the durable activation remains pending, emits a bounded delivery metric, and logs
a finite typed reason; dispatch does not fall back to another build or digest. The wire contract is
unchanged. Focused broker/runtime tests cover pin propagation, exact digest waiting, and immutable
worker matching. The PostgreSQL two-Host conformance now covers draining, reclaim, and stale
completion rejection. The PostgreSQL conformance and the complete A-to-B Host/worker restart
scenario pass with Testcontainers; they cover R8 and R9, including visibility and a stable journal.

`DurableActivationPort::activation_status` is an optional lightweight read of lease ownership and
terminal outcome that omits the stored task. PostgreSQL implements the projection; external
authorities may keep the default unsupported result, in which case the broker checks
the full idempotent record only when the lease expires. A Host with a live local worker waiter polls
the projection at a bounded interval, retires its stale local attempt when another Host reclaims the
lease, and returns the shared terminal result. `second_host_reclaims_and_completes_after_worker_loss`
in `hosting/src/transport_impl/engine_service/engine_worker/broker.rs` exercises two brokers over one authority;
the PostgreSQL status lifecycle is covered by
`durable_activations_preserve_fences_replay_and_terminal_cleanup` in
`hosting/tests/postgres/postgres_conformance.rs`. The PostgreSQL projection is also asserted by
`deployment_registry_is_shared_and_fenced` in
`hosting/tests/postgres/postgres_conformance.rs`.

| Surface | Projection and lifecycle evidence |
|---|---|
| CLI | `apps/cli/tests/admin_operations.rs::deployment_list_forwards_the_product_scope_and_limit` and `deployment_set_state_forwards_scope_and_command_metadata` |
| Rust | `sdk/rust/src/client/admin.rs::deployment_build_projection_matches_shared_lifecycle_corpus` |
| TypeScript | `sdk/typescript/packages/client/src/__tests__/admin.test.ts` — “reads and changes deployment build state from the shared corpus” |

## Operational CLI

The optional `flektorctl` binary delegates remote execution list/count/detail, timeline and
redacted journal reads, execution control, queue status, workers, deployments, schedules, migration,
and Host lifecycle commands to the public authenticated Control and Host Admin clients. The CLI
does not open a storage adapter or implement durable transitions. Operational commands require a
remote gRPC endpoint and bearer token; pages are requested explicitly and retain the Host cursor.
Execution visibility responses preserve their `indexedThrough` and lag metadata and warn when lag
exceeds five seconds. Host-backed receipt output includes scope, principal when returned, expected
revision when supplied, command ID, and the receipt; schedule writes also expose the observed
revision when the RPC returns one. `CreateSchedule` and
`BackfillSchedule` now record expected revision and authenticated principal in durable receipts;
`GetScheduleReceipt` selects the exact write or occurrence receipt by scope, schedule, command ID,
and receipt kind. `ApplyMigration` receipts return scope, principal, and expected revision and can
be recovered by execution plus command ID. `ListDeployments` is cursor-paginated with a scope-bound
keyset token, and workflow-filtered pages advance only past returned matches. See the
[CLI operating guide](../operations/cli.md).
Owners are `apps/cli/src/{operations/mod.rs,client.rs,admin_client.rs,commands/execution.rs}`;
focused RPC projection tests live in `apps/cli/tests/{operations.rs,admin_operations.rs}`.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

## Common SDK session contract

<a id="prueba-individual-de-nodos-graph"></a>
## Individual Graph node test

The embedded Host accepts `StartNodeTest` when composition injects a `DraftRevisionSource`. The
source loads `draftId` into `expectedRevision`; the Host validates the document, resolves Planner
fixtures, and dispatches one activity through that Host's registry and ports. SDKs project the RPC
as a one-time terminal-result handle: Rust `start_node_test_handle` and TypeScript
`startNodeTestHandle`. The result
does not create durable history and is no longer queryable after delivery. Composition without a
draft source rejects the operation with `Unavailable`; the verified scope is embedded with local
fixtures, without conformance against `flektor-api` or external draft services.
