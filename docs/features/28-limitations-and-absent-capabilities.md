<a id="limitaciones-y-funcionalidades-ausentes"></a>
# Limitations and unavailable features

<a id="resumen"></a>
## Summary

This chapter avoids turning architecture or tests into product promises. The Rust SDK is a public
entry point, but the local slice does not demonstrate a complete distributed deployment or a full
port matrix with concrete providers.

The TEST-01 cluster run provides limited evidence from a Linux aarch64 container hosted by Docker
Desktop on macOS: 17 of 20 ordinary tests passed, while three failed during durable-work recovery or
Kafka restart. A separate 121-second soak passed after restarting a Host during a timer and
restarting PostgreSQL and Kafka. These runs do not demonstrate a complete distributed deployment,
and they establish no throughput, latency, or deployment-capacity guarantee. See the
[TEST-01 session record](../analysis/measurements/2026-12-11-test-01-cluster-evidence.md) for the
commands, image digests, failures, and campaign limits.

Flektor 1.0 has no published throughput, latency, or deployment-capacity guarantee. Runtime limits
and cache capacities are configured ceilings; the capacity estimator is a static check, and
repository benchmarks have no release thresholds or production-load conclusions.

For 1.0, the Wasm component runner/WIT, Console, MCP, and SQL introspection are unsupported.
The WIT source path and digest remain listed in the contract bundle as compatibility inputs; its
status is explicitly unsupported and does not advertise a runnable Wasm extension surface.
Redis, Kafka, objects-S3, Vault, and business audit are internal
options, not announced deployment integrations. The
first-release deployment catalog lists PostgreSQL as its only durable database, plus OIDC, OTLP/stdout telemetry, and
environment- or file-backed secrets as supported integrations.

Public capabilities are classified by the [support rings](../reference/versioning-policy.md#support-rings).
Core includes Graph workflows, validation, canonical digests, expressions, stateless runtime,
PostgreSQL durability, the Plugin SDK, Rust and TypeScript SDK sessions, remote workers, schedules,
batch operations, migrations, tenancy and audit controls, and the HTTP and SQL connectors. The Code
extension is Extended. Other connectors, HTTP ingress, the Console, authoring tools, and Wasm
components are Incubating. Incubating Rust features use the `unstable-` prefix and TypeScript SDK
entry points use `@flektor-io/sdk/unstable/*`; these names state that the capability has no
compatibility promise. The versioned support inventory and current per-surface labels are generated
in the [feature status](../reference/status.md).

The control protocol and SDK sessions require an explicit organization, project, and environment;
the CLI resolves them from a context or explicit options. These values select workflow registry,
runtime profile, admission, execution, and audit data. Scope-bound Control credentials and a common
per-operation authorization check are implemented. This supports operational multi-tenancy between
tenants that trust the Host operator; it does not isolate mutually untrusted workflow authors in one
process. Organization-specific operator allow-sets and egress policies filter the shared Host
registry and network policy. Package installation and worker-concurrency limits remain Host-wide.
Environment secret handles can be restricted by organization through
explicit allowlists. Tenant offboarding is available through an audited, resumable Host Admin flow
that previews its scope, pauses admission, handles active executions, optionally exports archives,
and records progress while removing organization data and configuration.
Organization-wide execution, starts-per-minute, and activation quotas are available through
HostOptions defaults and the audited Host Admin API. Host Admin also provides bounded per-organization
usage windows of 1 hour, 24 hours, 7 days, and 30 days. It reports execution and activation counters
plus current quota consumption without tenant metric labels.
Host limits and retention apply to the whole Host. Use a separate Host and process when tenant code
must be isolated from process-wide settings and credentials.

<a id="resource-and-backlog-policy"></a>
The TypeScript SDK's opt-in `service` native profile enables in-process HTTP, Redis Cache,
Data Validation, and Decision Table providers, plus decimal expressions and OTLP. Availability
depends on the native asset for the selected target and profile. See
[managed runtime profiles](21-configuration-and-deployment.md#managed-typescript-runtime-profiles).

## Resource and backlog policy

These are the selected bounds and operator actions for the resource review. They do not add a
throughput or deployment-capacity promise.

| Resource and trust | Unit and bound | Enforcement and allocation ordering | Excess or operator response | Evidence |
| --- | --- | --- | --- | --- |
| File-backed secret; local operator-managed file | 64 KiB raw bytes by default; configurable from 1 byte to 1 MiB. | After no-follow open and handle metadata/permission checks, read at most `maxBytes + 1` before UTF-8 conversion. | Return `SECRET_RESOLUTION_LIMIT_EXCEEDED` without file contents. | Exact-limit, one-byte-over, growth, UTF-8, redaction, and bounded-reader tests in [`flektor-host`](../../hosting/src/secrets/file/mod.rs). |
| Durable execution timeline; authenticated workflow inputs | 50,000 entries per execution; warning at 80%. | The completion planner counts appended entries before materializing the larger view. It journals one `history.limit_warning` entry and exposes the flag in execution status and trace. | The transition that would exceed the cap fails the execution with `EXECUTION_HISTORY_LIMIT`. Its own terminal failure entries are exempt; history is never truncated. Use `continue_as_new` to start a fresh history and carry declared state. | Exact-limit, over-limit, terminal-exemption, warning-once, and replay-equivalence tests in [`flektor-runtime`](../../engine/runtime/src/engine/completion/policy/tests.rs); warning projection in [`flektor-contracts`](../../engine/host-api/src/domain/state/trace.rs). |
| Loopback startup cancellation; local caller | One boolean cancellation state per startup ID; 30 s timeout by default and 300 s maximum; four active or starting Hosts per process. | Tokio watch coalesces repeated requests; an atomic process-wide registration count rejects excess starts before blocking. | Repeated cancellation is idempotent. The fifth active or starting Host returns the existing invalid-argument status; stopping or cancelling releases its slot. | Concurrent cancellation, maximum registration, rejection, and slot-release tests in [`flektor-app-loopback`](../../apps/loopback/src/lib.rs). |
| Durable PostgreSQL outboxes; accepted internal obligations | Pending count and oldest age are exposed for five deliverable bounded outbox kinds. Warn at 5 min, pause new starts at 30 min, resume below 5 min. There is no total row or disk cap. | The Host reports warning/pause readiness and metrics use only the bounded `outbox` label. | New starts fail retryably with `HOST_BACKLOG_PRESSURE`; running executions continue and accepted obligations are never dropped. PostgreSQL capacity remains operator-owned; restore consumers and drain the backlog. OPS-01 WP2 owns the starting alert rule. | PostgreSQL observation in [`flektor-host`](../../hosting/tests/postgres/postgres_job_outbox.rs), admission/readiness warning-pause-recovery in [`flektor-runtime`](../../engine/runtime/src/policy/admission_gate/tests.rs) and [`flektor-contracts`](../../engine/host-api/src/host/readiness.rs); see the Growing outbox runbook. |
| Host listener connections; authenticated remote/local peers | 1,024 per engine, control, admin, worker, and ingress listener by default. The worker shares the engine socket. | Host budgets acquire before TLS or request allocation; current/rejected metrics and Host status use only listener kind. | Refuse new connections at accept time; established worker streams remain open. A proxy remains recommended for non-loopback deployments but is not required for this capacity ceiling. | Exact-cap, over-cap, and release in [`flektor-contracts`](../../engine/host-api/src/host/listener.rs); worker-stream saturation in [`flektor-host`](../../hosting/src/transport_impl/transport_io.rs); ingress status in [`flektor-host`](../../hosting/src/ingress_http.rs). |
| Process-local workflow definitions; Host-registered versions | 4,096 versions and 256 MiB canonical JSON by default; versions accept 1–1,000,000 and bytes 1 MiB–16 GiB. | Static registrations are checked before serving. Dynamic registrations share the same count and byte ledger; optional LRU removes only idle dynamic versions. The durable registry independently bounds its in-process definition cache to the version count. | Defaults preserve registrations below the limits. With eviction disabled, an addition over a limit fails with `FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL`; with LRU, only a version with no active execution is eligible. Durable records remain available for reload. | Registry ledger limit, eviction, in-flight, unregister, loader, and durable-cache reload tests. |

The selected values are defaults, not a throughput or deployment-capacity guarantee. Tune them to
the deployment's delivery objective and database recovery capacity. Durable timeline and outbox
limits, retention, and recovery details are in the [persistence guide](15-persistence-and-storage.md)
and the [operations runbooks](../operations/runbooks.md#outbox-acumulado).

Runtime profiles at tenant scope are resolved for new starts; existing executions retain pinned
profile versions. Host instances inside one process share selected singletons, including workflow
compilation and validated-document caches, redaction-plan cache capacity, and CAS retry policy.
The two-Host process-scope test is `two_hosts_in_one_process_show_the_process_scoped_cross_effect`
in `sdk/rust/tests/process_scope.rs`; the cache owners are documented in
[`23 — Security`](23-security.md#host-and-tenant-control-model) and
[`21 — Configuration and deployment`](21-configuration-and-deployment.md).

Managed local creation defaults to `in_process`. The Rust and TypeScript SDKs also offer an explicit
`process` mode that starts a packaged Host executable and connects through the same authenticated
loopback protocol. There is no silent fallback: a target without the executable returns a typed
startup error. `Flektor.connect` remains the explicit route to a separately managed Host.

The containment boundary depends on the fault and mode:

| Fault or resource | `in_process` | `process` |
| --- | --- | --- |
| Operator or bridge panic in an unwinding build | The bridge/operator boundary contains the panic; the affected call fails. | The same boundary contains the panic inside the child Host; the affected call fails. |
| `panic = "abort"`, double panic, stack overflow, or native fault in Host code | May terminate the consumer application. | Terminates the child Host; the session reports a typed process failure. |
| Retained execution payloads | New starts are rejected retryably at `limits.retainedPayloadBytes`; running executions continue. | The same Host limit applies inside the child. It does not cap other heap allocations. |
| Total Host heap or operating-system memory pressure | Shares the application address space; the retained-payload bound is not a process memory limit. | Has a separate address space, but no OS memory quota; the operating system can still terminate the child or the whole machine. |
| TypeScript `defineHostOperator` handlers | Run in the embedding application. | Still run in the embedding application through PortBridge and are not isolated by this mode. |
| Managed native plugin sidecars | Run in separate supervised processes according to the plugin execution policy. | Keep their existing sidecar boundary; process mode does not replace plugin sandbox policy. |

Since EMB-01, a Rust `in_process` session serves its Host in memory by default and binds no
listener: workflow operations reach the Host's services through its router in the same process, with
the same bearer-token check, scope credentials, and limits. Such a session reports no `endpoint`,
`token`, or `connection`, so external workers and tools cannot attach to it; choose
`SessionTransport::Loopback` on the builder to bind the authenticated loopback listeners. The
TypeScript SDK's `in_process` mode and `process` mode in both SDKs use the authenticated loopback
protocol for workflow operations and need permitted loopback listeners. The native bridge ABI manages
lifecycle only; process mode starts the `flektor-engine-host` executable without calling that ABI.
Rust callers that need direct Host composition continue to use the lower-level Host API. The Code
Wasm VM is not a full embedded workflow engine; see the [Core bridge guide](33-native-core-bridge.md).

| Deployment | Recommended mode | Reason |
| --- | --- | --- |
| Development | `in_process` by default; use `process` when reproducing Host crash behavior. | The default has fewer moving parts while retaining an explicit isolation option. |
| CLI | `process`. | The CLI already supervises a child Host and can terminate it independently from the command process. |
| API server | `process` for a managed local Host; use `connect` for a separately operated Host. | A Host fault should not take down the API server, while the remote route keeps lifecycle under the service operator. |
| Desktop application | `process`. | A Host fault should not terminate the user interface. Application-owned TypeScript handlers remain in the parent process. |
| Multi-tenant service | Separate process per trust boundary or tenant; use `process` for each managed Host. | Process-wide credentials, limits, caches, and plugin settings must not be shared across mutually untrusted tenants. This is not a sandbox for hostile code running in the application process. |

An in-process shutdown timeout can return status 5 while the Host's threads continue shutting down
inside the consumer process. In `process` mode, the SDK requests a drain, waits up to the configured
close deadline, and then terminates the child; the consumer process remains available.

<a id="no-disponibles-o-no-demostradas"></a>
## Unavailable or unproven

Node result caching has no published throughput or latency guarantee, and the B39 hit/miss
benchmark has not been run. A volatile provider is process-local; cross-process reuse requires an
explicit shared provider such as Redis. Default stores are best-effort background writes, while
`onError: "fail"` and `singleFlight: true` wait for the provider. Use the per-node trace and bounded
cache metrics to observe behavior; do not treat a cache hit as exactly-once execution or as proof
that an external effect is idempotent.

The `kernel.v1` interpreter is implemented for Rust and TypeScript and has a Rust Playground
scenario. Its 73-case shared corpus, including a `$call` function, passes in the Rust kernel and SDK
`TestSession`. TypeScript authoring simulation uses it for compatible workflows and reports the
selected engine; it falls back to `TestSession` for external operations, unsupported features, or a
missing generated Wasm artifact. Running the corpus against packaged Wasm and qualifying Node,
Alpine, and browser environments remain release gates. The profile rejects workflow retry and
timeout policies, owns no persistence or secret store, and requires the application to provide
function implementations, perform every external operation, and supply logical time and results.

<a id="riesgos"></a>
## Risks

Changing serialization, digests, errors, or persisted state can break replay or consumers. Secrets
may leak if handlers return or log them; Docker sockets and shell are privileged effects. A remote
worker is safe only when the Host maintains authentication, fencing, storage, and limits.

<a id="fuentes"></a>
## Sources

`ARCHITECTURE.md`, `README.md`, [24](24-versioning-compatibility-and-contracts.md), plugin-host and
connector READMEs, and [29. Feature catalog](29-final-feature-catalog.md).
