# Rust SDK

## Owns

The public Rust SDK facade and its supported API surface.

## Depends on

The private engine, plugin, host, connector, and extension modules composed into `flektor-sdk`.

## Does not own

Domain rules or implementation contracts owned by engine, connector, plugin, infrastructure,
transport, and hosting packages.

`flektor-sdk` is the published Rust entry point for Graph workflow authoring, optional Code,
stateless runtime composition, testing, and signed component bootstrap. The `postgres` feature provides opt-in PostgreSQL Host storage; Flektor does not ship SQLite support. The crate lives at `sdk/rust/`: public API
modules are in [`src/`](./), and the engine, plugin, protocol, storage, and connector packages own
their rules while being absorbed as internal SDK modules.

## Public API organization

- Crate-root `Workflow`, `WorkflowBuilder`, `NodeBuilder`, conditions, reports, diagnostics, and
  `explain` form the authoring and inspection surface.
- `code` (feature `code`, disabled by default) owns `CodeContext`, durable futures,
  replay, resolution, traces, registration, and code-log types.
- `runtime` exposes the managed runtime types and workflow handles used by the Rust SDK.
  `RuntimeBuilder::with_decimal_expressions(false)` disables service-only `$decimal` expressions;
  compositions that select a runtime profile without service capabilities should set this explicitly.
- Host options accept `listeners.<kind>.maxConnections` for the engine, control, worker, and admin
  listeners; each defaults to 1,024. `HostStatus.listener_connections` reports current accepted
  connections by bounded listener kind. Execution summaries and traces expose
  `history_limit_warning` so callers can rotate long-lived workflows with `continue_as_new` before
  the 50,000-entry default history cap.
- The Host process-local definition registry defaults to 4,096 versions and 256 MiB of canonical
  JSON. Configure `WorkflowRegistryLimits` with `RuntimeBuilder::with_workflow_registry_limits`;
  optional LRU eviction selects only idle dynamic versions. `FlektorRuntime::unregister_workflow`
  removes a dynamic version, and `RuntimeBuilder::with_definition_loader` loads exact missing
  versions from an application-owned source under the start deadline.
- `audit` exposes the versioned, neutral business-audit port, input/query types, opt-in volatile
  adapter, and (with `host-support`) capability bindings. A consumer adapter can implement
  `AuditStorePort` and run the shared scenarios through `testing::conformance`.
- `host::{AdapterBundle, HostBuilder, PersistenceBundle, QueueBundle}` exposes typed Host
  composition; `adapters` re-exports runtime port contracts and the optional conformance kit.
- With `protocol`, `Flektor` is the managed or remote SDK session. Its borrowed `workflows`,
  `executions`, `events`, `activations`, `plugins`, and `diagnostics` views organize operations
  over the session's shared connection. `activations.connection` exposes managed endpoint and
  credentials to an explicitly configured external worker integration using Connect. The public
  `worker::ActivationWorker` client opens the engine's gRPC worker stream with a canonical
  `WorkerHello`, typed frames, strict contract negotiation, and a bounded startup deadline.
  HTTPS uses bundled WebPKI trust roots. The consumer owns processing, heartbeats, token renewal, and
  reconnection; dropping or closing the client cancels the stream.
  `executions` and `ExecutionHandle` expose signal, query, and update; the executions
  family also exposes update-result lookup. Signal/update receipts return the idempotency key used
  for admission, while query results include the observed revision.
  `executions.batch` exposes typed batch preview, apply, status, pause, resume, and cancel
  operations. Apply with the preview ID and digest, keep one `command_id` for retries, and look up
  an uncertain response with `GetBatchRequest { command_id: Some(...) }`. The shared
  [batch operations guide](../../../docs/operations/batch-recovery.md) documents authorization,
  receipts, limits, and restart behavior.
- `testing` exposes the engine-backed `TestSession`, manual clock, scripted operator handlers,
  redelivery controls, execution results, traces, and offline replay checks; it is opt-in. The
  session uses volatile ports and does not prove durable recovery. Combine with `code` to test Code
  workflows through the mounted extension.
- `plugins::operators` is the SDK's operator package and backend-selection API.
- `plugins::api` reexports the neutral plugin contract. `plugins::{TypedOperator, TypedHandler}`
  provides typed Rust authoring, with optional `json-schema-derive` support for Schemars schemas.
- `protocol` and `host_support` enable internal host composition; generated protobuf modules are
  not re-exported as SDK APIs. `bindings` and connector/plugin modules are feature-gated.
- `host_support::external_execution` supplies validated invocation identities, Host-managed
  capacity reservations, and redacted errors for opt-in external-I/O connector providers.
- `objects-s3` is an internal, unannounced deployment integration, not part of the 1.0 profile. It
  exposes private Host infrastructure providers for S3-backed objects and PostgreSQL/S3 catalogs.
  It is distinct from `s3`, which enables the S3 workflow connector.
- `prelude` collects common Graph authoring, runtime, and optional testing names. With `protocol`
  it also exposes the session core. Code is
  imported explicitly from `flektor_sdk::code`.

The SDK is a composition facade. Graph invariants remain in `engine/host-api/src/domain`, Code VM
semantics remain in `hosting/src/code/shared_core`, and connector implementations
remain in `connectors`.
Avoid adding a second implementation of those rules in the public `src/` modules.

The SDK no longer exposes a hidden `engine_core` bridge. Internal composition imports come directly
from their owner packages, while curated public routes live under `client`, `host`, and the connector
facades. `scripts/internal/check_architecture.py` rejects reachable hidden public items and prevents
new imports through the removed engine-core bridge.

## Minimal usage

```rust
use flektor_sdk::Workflow;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workflow = Workflow::from_json(
        r#"{"apiVersion":"1.0.0","workflow":{"id":"hello","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{}}]}"#,
    )?;

    assert!(workflow.validate().valid());
    println!("{}", workflow.digest());
    Ok(())
}
```

`Workflow::parse` detects JSON or YAML, while `Workflow::from_json` and `Workflow::from_yaml` select
an explicit format. Parsing returns the standard SDK error with its diagnostics report. The default
`authoring` profile enables
`yaml`. Without it, JSON remains available and YAML input returns an `invalid_document` diagnostic.
Code that needs operator catalog validation uses the catalog-aware validation path exposed by the
authoring API.

## Playground

The executable public-API example is `examples/playground.rs`. Run it with
`cargo run -p flektor-sdk --example playground --all-features --locked`; it covers authoring, digest
generation, and workflow execution with the default in-memory runtime.

The private educational/conformance binary lives in `apps/playground`.

## Runtime composition

`Flektor::create` starts a stateless managed session with volatile stores and no business connector
packages installed. Its execution state is available only while the Host process is alive and is
purged after terminal result delivery. The Rust SDK exposes PostgreSQL durability behind the opt-in `postgres` feature. PostgreSQL schema migrations are explicit through `host::HostStorage`; the exact published artifact still requires clean-consumer and service-backed recovery evidence before release readiness can be claimed. A separately operated consumer
PortBridge remains available for supported remote integrations:

Every session is created with `Scope::new(organization, project, environment)`. Use
`with_scope(project, environment)` to derive another view in the same organization.

```rust
use flektor_sdk::{Flektor, HostOptions, ListenerOptions, Scope, SessionTransport};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = HostOptions::builder()
        .listener(ListenerOptions::default().with_port_bridge(
            Some("https://infra.example/flektor-port-bridge".into()),
            Some("consumer-owned-token".into()),
            Some(flektor_sdk::host::PortBridgeProtocol::Connect),
        ))
        .build()?;
    let app = Flektor::builder(Scope::new("example-org", "app", "development"))
        .options(options)
        .transport(SessionTransport::Loopback)
        .build()
        .await?;
    let remote = Flektor::connect(app.connection().expect("managed connection")).await?;
    remote.close().await?;
    app.close().await?;
    Ok(())
}
```

When the `plugin-manager` feature is enabled, `FlektorBuilder::bootstrap(ComponentBootstrapOptions)`
accepts an explicit project path, cache path, and offline flag separately from `HostOptions`. The
builder parses and normalizes the project in Rust and never searches parent directories. A project
that declares remote adapters can use `hostProfile` and `adapters[].endpoint` to configure a Rust
managed Host. Rust resolves each `authRef` through the configured secret resolver (or the
`secret-env` resolver), checks the endpoint's health and advertised identity, authorities,
contract/schema versions, ports, and capabilities, then routes the services through
`PortBridgeRouter` before the Host admits work. This integration is documented for the workspace composition. The published Rust package includes PostgreSQL only behind its explicit feature; no SQLite backend is provided.

Local adapter packages are resolved and prepared as artifacts but are not launched as Host
services; Host startup fails closed until a local adapter service manager exists. Remote adapters
are currently managed by the Rust SDK only. The versioned project `hostProfile` converts to
`HostProfileSelection` after Rust validates the supported profile version.

For signed connector packages, enable the opt-in `plugins` feature, pass a component project through
`bootstrap`, and build the Host. Online mode resolves the catalog and signed index, verifies the
selected artifact against configured trust roots, and starts the target-matched package. Offline
mode requires the corresponding lock, package cache, and consent to be prepared first. The default
`authoring` profile does not include `plugin-host`, so it does not activate native sidecars. An
unavailable first-party production trust root fails closed instead of accepting an unsigned package
or a test key.

The managed session owns its client, listeners and bridges. `Flektor::close` shuts down those
resources; closing a remote session leaves its external Host and workflows running. Flektor does not expose a file-based execution backend for the Host.
SQL connectors used by workflow nodes remain independent business-I/O integrations. HTTP, S3, and
other business connectors must be selected with a connector profile or installed through
`HostComposition`; absence of a profile selects no business connector package.

The managed Host reports its compile-time panic strategy in `GetInfo` and Host status. Under
`panic = "abort"`, the Host remains available but emits one startup warning and adds
`panic_strategy_abort` to readiness; a panic in an operator terminates the hosting process instead
of becoming an operator error. Rust callers can read the status field through
`Diagnostics::host_status_with_runtime_safety`.

Workspace compositions can add volatile extensions without replacing their execution store or queue:

<!-- snippet-ignore: HostComposition is a workspace-only API and is not exposed by the published 1.0 crate. -->
```rust,ignore
use flektor_sdk::host::{AdapterBundle, HostComposition};
use flektor_sdk::{Flektor, HostOptions, Scope};

let composition = HostComposition::stateless()
    .with_extensions(AdapterBundle::new())?;
let host = Flektor::builder(Scope::new("example-org", "app", "development"))
    .options(HostOptions::default())
    .composition(composition)
    .build()
    .await?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

`HostComposition::durable(adapters)` and storage adapters below describe workspace capabilities;
they are not available as a supported durable-storage integration in the assembled 1.0 crate. For
caller-operated remote adapters, `flektor_sdk::adapters::remote::PortBridgeRouter`
routes complete port operations across multiple authenticated transports before passing that router
to `RemotePortBridgeConfig::with_transport`. Each `PortBridgeAdapterDescriptor` binds ports and
atomic groups to one provider and verifies that the same service advertises its provider identity,
optional verified artifact target, contract/schema versions, capabilities, limits, and dependencies,
rejecting target mismatches and missing or cyclic provider dependencies at construction. Health and
capability preflight calls use a configurable five-second total deadline by default. This Rust composition does not
launch local packages; callers own their process lifecycle. `RemotePortBridgeLifecycle` also bounds
the full health/capability validation to five seconds by default and allows a separate deadline.
Managed SDK configuration still selects one consumer-operated PortBridge endpoint.

### Workspace adapter development

Workspace consumers can register an `OperatorHandler` through a neutral
`StaticConnectorPackage`, provide host-mediated secrets/capabilities, and install typed adapters
through `HostBuilder::adapters(AdapterBundle)`. A durable worker composition supplies
`DurableActivationPort` explicitly; readiness checks its exact v1 operations and guarantees. The
internal Rust bridge adapter maps that contract to the `durableActivation` port. Stateless Hosts do
not require that authority.

Workspace implementations import their contracts from `flektor_sdk::adapters::{state,queue,activation}`.
The opt-in `testing` feature exposes volatile `ReferenceStateStore`, `ReferenceJobQueue`, and
`ReferenceActivationAuthority` under `flektor_sdk::testing::adapters` for consumer conformance only;
they are not production Host defaults. An independent package exercises these contracts with
`cargo test --manifest-path tests/external-adapter-consumer/Cargo.toml --locked`.

The following in-repository integration test exercises the optional PostgreSQL adapter and Host composition. Release evidence still requires the published artifact, a clean external consumer, and a running PostgreSQL service:

```sh
cargo test -p flektor-sdk --features code,protocol,postgres,testing --test consumer_extensibility --locked
```

It covers registration, invocation, typed business failure, provider secret/capability access,
resource shutdown, and workspace composition of PostgreSQL activation storage into a durable Host.
The service-backed case requires Docker and `FLEKTOR_TEST_SERVICES=1`; a skipped test is not durable
recovery evidence. See
[persistence](../../../docs/features/15-persistence-and-storage.md).

With the `protocol` feature, `app.diagnostics.start_node_test_handle(NodeTestOptions)` starts one
Graph activity on the selected Host and returns a `NodeTestHandle` with its execution reference, status,
cancel, and one-shot typed result. This operation requires the embedded Host composition to provide
a draft-revision source; it does not create durable workflow history.

The session owns the result waits it starts. `Flektor::close` rejects new work, cancels active
waits, and waits for them (up to 30 seconds); on a managed session it also stops the Host, while a
remote session never stops its external Host or workflows.
`ExecutionHandle::close` and `NodeTestHandle::close` discard a handle's local result delivery
without cancelling the workflow. `result` consumes the delivery once and leaves no response or
trace in the handle; read the trace from `ExecutionResult.trace`. Prefer `close` (or dropping
every clone) for a handle whose result you do not consume. See
[remote execution](../../../docs/features/20-host-workers-and-remote-execution.md).

Remote unary responses are read through a bounded decoded-byte reader. `HostOptions` configures
`response_max_bytes` (8 MiB by default, 1–64 MiB) and `error_response_max_bytes` (64 KiB by
default, 4–256 KiB); `Flektor::connect` uses the defaults.

## Typed Host configuration

The `flektor_sdk::host` module provides constructors and consuming setters for Host durability and
adapter sections. `HostOptions::builder().build()` checks configuration relationships synchronously;
provider startup later resolves secrets and authenticates to external services. The existing
`HostDurabilityOptions::Postgres { ... }` literal remains available for source compatibility.

```rust
use flektor_contracts::ports::SecretRef;
use flektor_sdk::host::{
    HostAdapterSections, HostCoordinationOptions, HostDurabilityOptions,
    HostExecutionOptions, HostWorkerOptions,
};
use flektor_sdk::{HostOptions, StorageOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let coordination = HostCoordinationOptions::redis("rediss://redis.example:6380", "orders")?
        .with_username("flektor")
        .with_password(SecretRef::new("env:REDIS_PASSWORD"));
    let storage = StorageOptions::default()
        .with_durability(
            HostDurabilityOptions::postgres(SecretRef::new("env:DATABASE_URL")),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_coordination(coordination));
    let options = HostOptions::builder().storage(storage).build()?;
    let _ = options;
    Ok(())
}
```

The same API has constructors for Kafka queues and event sources, OIDC callers, HTTP ingress routes,
business audit, Vault, S3-compatible object storage, and visibility scopes. Builders validate
secret-reference shape, scopes, schemas, bounds, duplicate routes and names, job-topic conflicts,
and transport policy without connecting to a service. See the [Host configuration guide](../../../docs/features/21-configuration-and-deployment.md#rust-host-option-constructors).

## Durable promise callbacks

After validating a third-party callback in the application backend, settle the opaque promise
token through `app.events().promises().resolve` or `reject`, then inspect it with `get`. The SDK
returns a typed receipt and never includes the bearer token in a promise view. Reuse one
idempotency key for retries; the same outcome returns the stored receipt and a different outcome
returns `PROMISE_CONFLICT`. Code handlers create awakeables with
`CodeContext::promise_create_awakeable`; the token is delivered only after replay reaches the
creation command, and its TTL is capped at 24 hours. A durable Host needs the PostgreSQL
[`promises` module](../../../hosting/postgres.md#schema-modules) and its `promise_escrow_key`.

## Durable schedules

Schedule management is nested under `app.workflows().schedules()` and returns typed records and
receipts. See the shared [schedule guide](../../schedules.md) for the definition shape, backfill
bounds, permissions, and versioned errors. Reuse the same trigger ID and command ID after an
uncertain response.

```rust
use flektor_sdk::Flektor;

async fn trigger_schedule(app: &Flektor) -> Result<(), Box<dyn std::error::Error>> {
    let receipt = app
        .workflows()
        .schedules()
        .trigger("hourly", "manual-1", "trigger-1", Some(1))
        .await?;
    let _ = receipt;
    Ok(())
}
```

## Error text stability

The stable catalog contract includes `scope`, `code`, `category`, `retryable`, `terminal`,
`pausable`, `since`, and documented `details` keys. SDK behavior uses error identity and
classification; the envelope `message` and catalog `description` and
`recommendedAction` are explanatory text that may change; do not branch on them. Catalog and SDK
error text are English, with no localization planned. Future localized output would use separate
message keys and remain outside the wire contract.

Core Graph diagnostics retain their authoring paths and stable codes. The shared
[`validation-diagnostics.json`](../../../contracts/1.0.0/fixtures/validation-diagnostics.json)
corpus checks representative paths and remediation hints; Code registration errors have no source
location because the typed registrar error does not carry one. The full diagnostic evidence is in
the [diagnostic audit](../../../contracts/1.0.0/fixtures/validation-diagnostics.json).

Code is imported explicitly and stays outside the Graph document model:

```rust
use std::error::Error;

use flektor_sdk::code::host::{CodeEntrypointFuture, CodeWorkflowDefinition};
use flektor_sdk::code::runtime::{CodeContext, CodeError};
use flektor_sdk::{Flektor, WorkflowRef};
use serde_json::Value;

fn normalize<'a>(ctx: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move {
        let _ = ctx;
        Ok::<_, CodeError>(input)
    })
}

async fn register_and_run(app: &Flektor) -> Result<(), Box<dyn Error>> {
    let definition = CodeWorkflowDefinition::builder("normalize", "1.0.0")
        .entrypoint("normalize", normalize)?;
    let registration = app.register(definition).await?;
    let _result = app.run(registration, serde_json::json!({})).await?;

    let _namespaced = WorkflowRef::in_namespace("orders", "normalize", "1.0.0");
    Ok(())
}
```

The builder returns a registration that is already pinned to its resolved reference. When a
reference must be constructed directly, `WorkflowRef::new(workflow_id, version)` accepts two
arguments; use `WorkflowRef::in_namespace(namespace, workflow_id, version)` for an explicit
namespace.

The module is enabled with `--features code`; register workflows with
`CodeWorkflowDefinition::builder`. The common Worker registration API and `WorkflowRef` are shared
with Graph. See [Code extension](../../../docs/features/31-code-extension.md) for module
ownership and the execution boundary.

## Features

The default is `authoring`, which provides Graph authoring and validation without Host-only
runtime dependencies such as `sysinfo`, `tar`, `zstd`, `tonic`, and `axum`. Local Host startup and
remote connections are opt-in profiles:

| Profile | Enables |
| --- | --- |
| `authoring` | Workflow authoring and validation; raw node-cache envelopes |
| `runtime` | Managed stateless Host, `Flektor::create`, protocol, bounded egress, component management, and compressed node-cache envelopes |
| `server` | `runtime` plus HTTP ingress |
| `client` | Authenticated remote sessions through `Flektor::connect` |
| `postgres` | `runtime` plus PostgreSQL Host storage and migration APIs |
| `code` | `runtime` plus Rust Code workflows |
| `plugins` | `runtime` plus signed component host and manager |
| `testing` | `runtime` plus engine-backed test sessions and conformance helpers |
| `kernel` | Host-free workflow interpretation |

The release workflow checks direct workspace builds of each documented profile and packages the
six Rust owner manifests without an assembly step.

The opt-in `decimal` feature enables the deterministic `$decimal` formula operator alongside the
existing `$math` operator. Without `remote-url`, URL-shaped remote references fail closed; without
`schedules-tz`, only UTC schedules are accepted; without `yaml`, JSON authoring remains available.
The SDK also keeps lower-level feature switches for workspace compositions. HTTP and SQL are the
Core connector families. Other connector and provider features are Incubating and carry no
compatibility promise; the unprefixed names are transitional aliases retained before the first
registry release. The internal `bindings` feature is used by workspace Wasm bindings and is not part
of the published API. The following integration features are available to in-repository
compositions:

- `host`, `protocol`, `egress`, and `plugin-manager` for narrower workspace compositions;
- `json-schema-derive` for typed plugin operators that derive schemas from Rust types;
- `python` implies Host support to install the durable external-execution reservation bridge;
- `node-cache-compression` enables compressed result-cache envelopes independently of `runtime`;
- `host-support` opts into the provider-composition layer (not raw protobuf SDK modules);
- `unstable-redis` for the private, unannounced Redis-backed distributed-control provider; it is off by
  default and is not selected by the 1.0 deployment catalog;
- `unstable-python`, `unstable-dataframe`, `unstable-cache`, `unstable-data-validation`, and
  `unstable-decision-table` connector compositions;
- `bindings` for private C ABI and Wasm modules, retained in the workspace for future work.

Feature names, defaults, implications, and public re-exports are compatibility-sensitive. `Flektor`
is always importable, but `Flektor::create`, `FlektorBuilder`, and local Host composition require
`runtime`; `Flektor::connect` requires `client` or the lower-level `protocol` feature. The `authoring`
profile is a consumer build-size and compile-time choice and does not shrink the `.crate` download.
`plugin-host` does not imply `plugins`, but enabling `plugin-host` alone exposes the
`plugins::host` module. The plugin API remains independently opt-in.

The internal Wasm artifact is built for repository development with
`cargo build -p flektor-sdk --no-default-features --features bindings --target wasm32-unknown-unknown`.
The `bindings` feature is excluded from the assembled 1.0 SDK package. This build path is not a
supported 1.0 integration. `host-support` opts provider code into native workspace builds; the
published `postgres` feature enables PostgreSQL Host durability and its promise storage.

## Errors, ownership, and async behavior

Authoring returns structured `Report` diagnostics. Durable-code and operator APIs expose their own
typed errors, while runtime errors originate in the private engine facade. Preserve stable codes
and structured context when translating an error for a caller.

The runtime uses Tokio. Values crossing spawned tasks or persistence boundaries are owned; parsing,
validation, and canonicalization should borrow where practical and avoid redundant JSON copies.
Do not add shared ownership or dynamic dispatch solely to make a public signature convenient.

## Testing and compatibility

Focused tests live beside SDK modules. `tests/public_surface.rs` checks common root imports and
feature-gated runtime/testing access. When changing a feature, validate default, no-default, and
all-feature builds:

The `flektor-sdk` testing feature exposes SDK-owned test sessions and conformance helpers.
Provider network-fault fixtures remain in the private `flektor-hosting-testkit` package and are
used directly by workspace integration tests; they are not part of the published SDK API. See
[provider fault kit](../../../docs/features/25-testing-and-validation.md#rust-changes) and the
connector-specific [`HTTP`](../../../docs/features/18-05-http.md) and [`S3`](../../../docs/features/18-12-s3.md)
evidence.

```sh
cargo test -p flektor-sdk --all-features --locked
cargo check -p flektor-sdk --no-default-features --locked
./scripts/check.sh sdk-features
```

Before finishing, run `./scripts/check.sh` from the repository root. Public API, serialized
documents, diagnostics, canonical digests, feature wiring, and re-exports require the compatibility
review described in the compatibility guide below.

## Related documentation

- [SDK workspace](../../../README.md)
- [Code shared core](../../../docs/features/31-code-extension.md)
- [Repository architecture](../../../ARCHITECTURE.md)
- [Compatibility](../../../docs/features/24-versioning-compatibility-and-contracts.md)
- [Scripts](../../../scripts/README.md)
