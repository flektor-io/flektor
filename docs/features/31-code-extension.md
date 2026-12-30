<a id="extensión-code"></a>
# Code extension

<a id="propiedad-y-opt-in"></a>
## Ownership and opt-in

The Code Wasm bindings expose Code authoring and VM capabilities; they are not a complete embedded
workflow engine. They do not replace the Rust durable engine, managed Host, or authenticated
execution protocol. SDK embedding and platform limits are documented in
[the Host execution model](20-host-workers-and-remote-execution.md#sdk-embedding-model) and
[the native Core bridge chapter](33-native-core-bridge.md).

Code is an internal, optional extension. It is not part of the Graph model and does not create a
separate public Cargo crate. Rust enables it with `--features code`, which is disabled by default;
`flektor-sdk` remains the durable execution SDK while `flektor-plugin-sdk` and `flektor-contracts`
publish neutral contracts; `flektor-core` owns the optional host-free interpreter. The
`#[workflow]` attribute and `flektor-macros` crate were
removed; workflows are registered with `CodeWorkflowDefinition::builder` (source:
`hosting/src/code/code_host.rs`).

The Rust SDK defaults to the `authoring` profile. `code` adds the managed runtime and Rust Code
workflows; PostgreSQL durability remains the separate `postgres` profile. The published loopback
bridge has one `runtime` build containing Graph, Code, generic component management, and PostgreSQL; its `conformance` build remains a CI artifact with test adapters and provider fixtures.
Installing a plugin does not add or change a workflow extension owner.

The TypeScript SDK accepts only `runtime` in `flektor.json` and `flektor.lock`; the schema rejects
`graph` and `code` in 1.0. The universal SDK package embeds one native archive for each supported
target. Its manifest selects the `runtime`, `service`, or `testing` profile; local Host startup
verifies and extracts the packaged archive without a runtime network request. Remote `connect` and
SDK imports do not load native assets. See
[native bridge distribution](33-native-core-bridge.md#distribución-y-matriz-de-targets).

| Responsibility | Owner |
| --- | --- |
| Identity, catalog, and `WorkflowRef` | `flektor-contracts` |
| Host/Worker lifecycle and durable coordination | `flektor-host` and `flektor-runtime` |
| Graph JSON/YAML, validation, and Graph compilation | `flektor-core` and `flektor-contracts` |
| Code context, manifests, VM, and codecs | `hosting/src/code/` in `flektor-host` |
| Neutral seam between runtime and extensions | `engine/core/src/engine_api/` |
| Optional public Rust facade | `hosting/src/code/mod.rs` |
| Portable VM and envelopes | `hosting/src/code/shared_core/` |
| Host-free kernel Wasm binding | `engine/core/src/kernel/wasm_binding.rs` |

<a id="code-port-execution"></a>
## Code port execution

The current registration preflight accepts only the `run` entrypoint with JSON input. Declared Code
capabilities must name mounted ports (`clock`, `idGenerator`, `stateStore`, `workflow`, or a
configured `app.*` handler); an unavailable capability is rejected as `PORT_NOT_CONFIGURED` with
its name in `details.port`. The Code capabilities report lists mounted application handlers as well
as the base ports. `CodeContext.port.invoke(port, operation, args)` performs a durable unary call;
`CodeContext.port.stream(port, operation, args)` returns a bounded async stream. Each call uses the
scope, execution, node, attempt, activation, invocation, and idempotency identity prepared by the
kernel. Invocation results, stream items, and stream completion are boundary outcomes, so replay
does not redispatch recorded provider work and rejects changed inputs. Providers are mounted by the
Host and receive cancellation and deadlines from the runtime. Code does not provide secrets or
implicit external I/O.

Core does not define Code contexts, codecs, or payloads. The shared catalog preserves identity
`(scope, workflow_id, version)` without adding a type discriminator. Extension registrations store
the owner and an opaque artifact.

<a id="typescript-host-composition"></a>
## TypeScript Host composition

The TypeScript SDK can register a Code workflow in a managed Host and call it from a Graph node
with `WORKFLOW_CALL`, using the child's workflow ID and exact version. Declare both schemas on the
Code definition so the manifest records the callback's input and output contract. Before invoking
the callback, the managed Code worker validates its input against `inputSchema`.

Application-owned I/O belongs inside `CodeContext.boundary`. For example, the application can keep
a store client out of the workflow document and record only the result:

```ts
import { defineCodeWorkflow } from '@flektor-io/sdk/code';

declare const preferenceStore: {
  get(customerId: string): Promise<string | null>;
};

const readPreference = defineCodeWorkflow<
  { customerId: string },
  { value: string | null }
>({
  id: 'read-preference',
  version: '1.0.0',
  inputSchema: {
    type: 'object',
    required: ['customerId'],
    properties: { customerId: { type: 'string', minLength: 1 } },
    additionalProperties: false,
  },
  outputSchema: {
    type: 'object',
    required: ['value'],
    properties: { value: { type: ['string', 'null'] } },
    additionalProperties: false,
  },
  run: async (context, input) =>
    context.boundary(
      'read-preference',
      { customerId: input.customerId },
      async (value) => {
        const { customerId } = value as { customerId: string };
        return { value: await preferenceStore.get(customerId) };
      },
    ),
});
```

In a stateless Host, a boundary handler runs once per execution, and its result is not retained
across a Host restart. In a durable Host, the boundary result is recorded for replay. A crash after
the external handler returns but before the record commits can run the handler again, so it must be
idempotent or tolerate repetition. I/O performed outside `boundary` is not recorded and is outside
the replay guarantee. The lower-level Code port APIs have their own provider and stream contracts;
this boundary rule applies to TypeScript application callbacks.

For a failed child, `WORKFLOW_CALL` returns the child's `workflowStatus: "failed"` in its flattened
output while the call node itself succeeds. Route that outcome with an `on: succeeded` edge and a
`when` condition on `@node.<call>.output.workflowStatus`. The child's stable error code is not
forwarded in this projection. An `on: failed` edge handles a failure of the call operation itself,
such as a missing registration.

The child activation's inline input or output is limited to 4 MiB; a returned command batch is
limited to 8 MiB. `WORKFLOW_CALL` depth is limited to 64 child edges; see the
[workflow composition limits](07-workflow-definition-and-composition.md#versionado-composición-y-restricciones).
A caller node timeout is delivered through the Host job queue. A running Code callback occupies a
worker slot until it returns; with the default worker concurrency of one, the parent's timeout wake
can wait behind that callback. Configure spare worker concurrency when a timed call may outlast the
callback.

<a id="registro-y-referencias"></a>
## Registration and references

The Rust SDK uses `app.register(definition)` for Graph and for Code definitions when the extension
is available. The Host mounts the Code-specific registration path alongside the shared control
plane. The activation stream and session lifecycle do not fork.

`WorkflowRef` lives in the shared SDK and does not distinguish Graph from Code. It includes a
namespace and environment, a workflow ID, and exactly one version or tag selector. Simple Rust
constructors use `default` for namespace and environment; `in_scope` and `in_scope_by_tag` allow
both to be selected explicitly:

```rust,ignore
use std::sync::Arc;

use flektor_sdk::code::host::{CodeEntrypointFuture, CodeWorkerRegistry, CodeWorkflowDefinition};
use flektor_sdk::code::runtime::{CodeContext, CodeError};
use flektor_sdk::host::HostComposition;
use flektor_sdk::{Flektor, HostOptions, Scope};
use serde_json::json;

fn normalize<'a>(ctx: &'a mut CodeContext, input: serde_json::Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move {
        let _ = ctx;
        Ok::<_, CodeError>(input)
    })
}

let definition = CodeWorkflowDefinition::builder("normalize", "1.0.0").entrypoint("normalize", normalize)?;
let mut workers = CodeWorkerRegistry::default();
workers.register_workflow(definition.clone())?;
let extension = flektor_sdk::code::host::workflow_extension(Arc::new(workers))?;
let app = Flektor::builder(Scope::new("example-org", "code-demo", "development"))
    .options(HostOptions::default())
    .composition(HostComposition::stateless().mount_workflow_extension(extension))
    .build()
    .await?;
let registration = app.register(definition).await?;
let result = app.run(&registration, json!({"orderId": 42})).await?;
app.close().await?;
```

Code workflows use the same Host schedule dispatcher as Graph workflows. Schedule management is
available as `workflows.schedules` in the SDKs; the Host validates the registered workflow reference
before persisting the schedule, and dispatch follows the normal registered-workflow and activation
paths. Code SDKs do not own a separate scheduler or change Code replay semantics. The shared
schedule DTOs and supported limits are documented in the [schedule guide](../../sdk/schedules.md)
and evidence.

<a id="ejecucion-durable-comun"></a>
<a id="ejecución-durable-común"></a>
## Shared durable execution

The neutral seam in `engine/core/src/engine_api/` defines the owner, opaque artifact, registrar, executor,
activation context, and command batch. Core resolves the registration and dispatches only to the
mounted owner. A missing extension does not fall back to Graph. Identity and digest are validated
when execution pins are loaded.

Rust mounts entrypoints through `Flektor::builder`, `HostComposition`, and `CodeWorkerRegistry`.
The shared runtime claims the job and preserves lease/fence, replay commands, notifications, owner
state, cursor, journal, and suspension in the same Graph execution cycle. For external callbacks,
the neutral `WorkerActivationPort` contract dispatches `ActivationIntent` to the shared durable
broker; the extension result omits bearer credentials and retains outcome, activation ID, delivery
attempt, and fence. `RuntimeBuilder::worker_activation_port` installs that bridge; it does not
create another activation source. Core resolves `workflow_call`, `send`, timers, and state effects;
completing each batch commits state with the node's durable transition. Replay reconstructs handles
and verifies fingerprints before invoking the extension again.
Code activation replay accepts up to the shared journal limit of 100,000 commands, notifications,
and boundary outcomes. Each returned batch remains bounded to 256 commands and 64 boundaries; the
per-activation batch limit is separate from the accumulated replay history.
The local Host test `local_code_workflow_completes_more_than_300_replay_steps` completes 301 timer
steps through replay. The PostgreSQL test `postgres_code_replay_over_300_entries_recovers_after_runtime_restart`
builds a 302-command journal from 300 state writes, a zero-delay batch-boundary timer, and a pending
restart timer. It reads the canonical `workflow_extension_state` journal and keeps each worker batch
within the 256-command limit. With real PostgreSQL it shuts down the first Runtime with the restart
timer pending, recovers the execution in a new Runtime, and finishes with the 302-command journal
unchanged; it does not claim unbounded history or exactly-once external effects.

### Code workflow evolution and worker build pinning

The SDK version in a Rust Code manifest identifies the artifact format, not the installed package.
It stays the same across compatible releases, so an SDK update keeps the digest of a workflow and
its running executions find their code.

Every Code manifest reserves the `version` command in its digest. Rust workflows call
`ctx.version(change_id, min_supported, max_supported).await?`; TypeScript workflows call
`await context.version(changeId, minSupported, maxSupported)`. IDs must contain 1–128 UTF-8 bytes,
and the supported bounds are ordered `u32` values. The first call records the selected version in
Code-owned opaque state without consuming a shared command index or completion handle. Replay
returns the recorded choice, and another call with the same ID keeps the first choice. When replaying
an execution that predates the marker, Code selects the minimum if a shared journal command remains
at that position and the maximum otherwise. A recorded choice outside the new range produces the
pausable `CODE_VERSION_UNSUPPORTED` error with the change ID and bounds in details.

The Code worker contract is `durable-code-worker-v3`; older boundary-only extension state is read
and upgraded on the next write. Core stores Code boundary/version history as opaque owner data. The
common replay command and notification journal is a typed append-only record alongside generic
extension state, with opaque bytes encoded as base64. Worker task JSON is unchanged and is serialized
directly from borrowed journal entries. Pre-1.0 snapshots using the former generic journal keys have
no dual-read path; see [persisted execution view compatibility](24-versioning-compatibility-and-contracts.md).

For a Code rollout, register the new worker build and wait until it is ready, then move the rollout
policy for new starts. Drain the old build from new placement while its assigned leases finish. Keep
the build available until its pinned active executions finish, then retire it. The Host rejects an
early retirement and reports counts without execution IDs. See [worker rollout and replacement](../operations/worker-rollout.md#roll-out-a-deployment-build).
For a Code branch, raise `min_supported` only after the count by pinned workflow version
shows that no live execution still needs the retired value.

`CodeWorkflowBuilder` can declare named signal, query, and update handlers. These declarations are
included in the versioned Code manifest and its digest. Query callbacks read a committed snapshot;
the Host routes them through the mounted extension and returns the observed revision. Update
handlers use `CodeUpdateHandler::new(validate, execute)` so payload validation runs before durable
admission and the execution callback runs under a persisted claim; PostgreSQL commits the result and
replacement snapshot atomically. The mounted Code extension resolves Signal declarations; the Host
persists an idempotent receipt and recoverable `ExtensionWake` in PostgreSQL, and the next Code
activation receives the signal envelope as its input. Evidence: `hosting/src/code/code_host.rs`,
`hosting/src/embedded_host/message_control.rs`,
`hosting/src/storage_postgres_implementation/ingress.rs`,
`hosting/src/storage_postgres_implementation/execution.rs`,
`engine/runtime/src/engine/execution/node/run.rs`, and
`sdk/rust/tests/message_control/`.

Tests in `hosting/src/host/product/mod.rs` exercise all four routes in the same Rust Host:
Graph→Graph, Graph→Code, Code→Graph, and Code→Code. They include resuming Code after a child call
and a Graph defer that starts and runs Code. Tests also cover direct Code startup, owner/digest
pins, dispatch through the shared catalog, the real result from a `Run` boundary, and idempotent
settlement of a promise from Code.

<a id="comandos-implementados-y-brechas"></a>
## Implemented commands and gaps

The shared resolver is in `engine/runtime/src/engine/execution/node/run.rs`.

| Command | Current behavior |
| --- | --- |
| `Input` | The VM validates it at invocation start. |
| `Run` | Persists the boundary's actual inline result as a notification; rejects blob results that have not been hydrated. Rust/TypeScript cross-SDK execution conformance is still missing. |
| `Sleep` | Persists the timer and resumes the same job. |
| `Call` / `Send` | Resolves version or tag and scope in the catalog; the shared ABI preserves the target environment or inherits the parent execution's environment if omitted. Call waits for/replays the receipt, and Send uses idempotency. |
| `GetState` / `SetState` / `ClearState` | Persists bytes/content type in the owner's namespaced state. |
| `GetPromise` | Looks up a promise from the current execution; waiting suspends through the shared scheduler and resumes from the journal. |
| `CompletePromise` | Resolves/rejects through the execution's own reference and active claim; requires JSON or `Void` and uses retry-safe settlement without a bearer. |
| `Output` / `End` | Advances the cursor; the batch outcome determines output or termination. |
| `Cancel` | Runs the shared Host's durable cancellation; it must be the last command in the batch. |
| `Version` | Records and replays a Code-only version decision in opaque extension state; it consumes no shared command index or completion handle. |
| `CreateAwakeable` | |
| `Attach` | Receives `ExecutionRef`, validates that the run exists in the same `ProductScope`, and returns that reference as JSON. It does not wait for completion. |
| `GetOutput` | Receives `ExecutionRef`, returns the terminal result/error, or suspends and checks through the shared scheduler until the run finishes. References outside the `ProductScope` are rejected. |

`Attach` and `GetOutput` require an explicit `ExecutionRef` (`executionId` + `runId`). `Attach`
confirms the reference without waiting for the result; `GetOutput` waits for a terminal state and
replays the output or error through durable notifications and the shared scheduler. For safety,
both restrict the reference to the same `ProductScope`. The TypeScript Code API types these
references as `CodeExecutionRef` (`executionId` + `runId`); the reference `LocalFlektorRuntime` does
not resolve durable execution and leaves `attach`/`outputOf` without an adapter, so it fails
explicitly instead of treating an execution as a workflow target. Evidence is in
`sdk/typescript/packages/runtime/src/local.ts` and
`sdk/typescript/packages/runtime/src/__tests__/runtime.test.ts`. A Code v2 task contains
`workflowId`, `workflowVersion`, and an `activationId` bound to invocation identity; it does not
duplicate `leaseToken` or `fence`, which belong to the shared Worker envelope. The task's
`activationId` identifies the logical Code invocation and remains stable during replay; the Worker
envelope's `activationId` identifies the concrete durable payload and can change as commands advance
or notifications arrive. Each SDK retains the external ID when emitting completion and validates the
logical ID in the task against `identity.invocationId`.

`Cancel` uses the shared durable lifecycle and is validated as the last batch command. `GetPromise`
uses `DurablePromisePort` and shared subscriptions; its journal stores the reference and cursor,
never the bearer token. `CompletePromise` settles owned promises with idempotent retries. The port
contract requires separate encrypted escrow storage, idempotency, fencing during recovery,
idempotent acknowledgment after commit, and internal replay recovery. The internal contract is in
`engine/host-api/src/ports/runtime.rs`, its remote forwarding in
`engine/runtime/src/adapters/remote/workflow.rs`, and its test double in
`engine/runtime/src/local/volatile/promise.rs`; the latter keeps the bearer in memory only and does not
prove encryption at rest. The integrated test in `hosting/src/host/product/mod.rs` verifies that the
callback receives a token and the snapshot stores only the marker. `Run` commits the result produced
by the executed boundary; conformance for this result across Rust and TypeScript callbacks is not yet
implemented.

<a id="ausencia-de-extension-y-conflicto-de-registro"></a>
<a id="ausencia-de-extensión-y-conflicto-de-registro"></a>
## Missing extension and registration conflicts

An execution pin with a missing owner fails with `extension_unavailable`. Changing the registered
owner, digest, or binding does not replace the executable already mounted; identity conflicts end
with `RegistrationConflict`. Checks are in `engine/runtime/src/engine/wiring.rs`,
`engine/runtime/src/engine/wiring/tests.rs` y
`hosting/src/code/code_host.rs`.

<a id="contratos-y-verificacion"></a>
<a id="contratos-y-verificación"></a>
## Contracts and verification

Relevant checks:

```sh
cargo check -p flektor-sdk --no-default-features --locked
cargo test -p flektor-sdk --no-default-features --features testing --locked --lib graph_workflow_call_starts_a_registered_graph_child
cargo test -p flektor-sdk --all-features --locked --lib graph_defer_executes_and_pins_a_real_code_entrypoint
cargo test -p flektor-sdk --all-features --locked --lib defer_depth_limit_records_failure_without_starting_an_extension_child
cargo test -p flektor-sdk --all-features --locked --lib the_same_catalog_identity_cannot_change_owners_between_graph_and_code
cargo test -p flektor-sdk --all-features --locked --lib local_workflow_call_rejects_a_missing_selector_instead_of_defaulting
cargo test -p flektor-sdk --all-features --locked --lib executor_failure_is_preserved_without_falling_back_to_another_owner./scripts/check.sh all./scripts/check.sh conformance --json./scripts/check.sh contracts --wasm./scripts/check.sh coverage
```

The implementation matrix links each criterion to its owners and tests. Cross-validation uses this
repository's SDKs, fixtures, and Playground; it does not run `flektor-tests`, `flektor-api`, or
external services.
