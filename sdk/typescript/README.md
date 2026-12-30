# Flektor TypeScript SDK

Write a workflow, add your own operations, and run it in your process or against a remote Host.
Install only `@flektor-io/sdk`.

<a id="instalacion"></a>
<a id="instalación"></a>

## Installation

```sh
npm install @flektor-io/sdk
```

## First workflow

```ts
import { defineHostOperator, Flektor, Workflow } from '@flektor-io/sdk';

const app = await Flektor.create({
  scope: { organization: 'acme', project: 'shop', environment: 'development' },
  hostOperators: [
    defineHostOperator({
      kind: 'APP.PAYMENT:CHARGE',
      run: ({ total }: { total: number }) => ({ receipt: `paid-${total}` }),
    }),
  ],
});

const workflow = Workflow.fromYAML(`
apiVersion: "1.0.0"
workflow: { id: "checkout", entry: ["charge"] }
nodes:
  - id: "charge"
    operation: "APP.PAYMENT:CHARGE"
    input: { total: "@event.total" }
edges: []
`);

try {
  const registration = await app.register(workflow);
  const { status, output } = await app.run(registration, { total: 40 });
  console.log(status, output);
} finally {
  await app.close();
}
```

An operation has the `at_least_once` effect until you declare another `effect`. To report a failure,
throw `HostOperatorError` with a code and a message. The [examples](../../examples/README.md) show
retries, compensation, events, and schedules.

To record what an operation does, call `context.logger` (`debug`, `info`, `warn`, or `error`). The
records go to `adapters.observability.logSink`; without a sink they are discarded, and a failing
sink does not fail the operation. Built-in `core.*` operators do not write log records.

## How the local runtime loads

The host-free Kernel API is available from the `@flektor-io/sdk/kernel` subpath. The SDK installs the
runtime package of your platform as an optional dependency; do not import that package.

`Flektor.create(options)` loads the private Rust Core bridge (`flektor.core-bridge`, ABI 2) through
`koffi`; it does not launch a child process. The SDK tarball contains its profile manifest and
declares an exact-version optional runtime package for each released target. The matching target
package contains the verified native payload files. On local create, the runtime selects `graph` or
`graph-code` from the explicit project (or compatible SDK metadata), verifies the selected payload
and library identity, ABI, contract, capabilities, version, size, and SHA-256, then loads it from the
local cache. Local Host startup needs no network after npm installation. Importing the SDK root and
`Flektor.connect()` do not load native runtime assets. An explicitly configured
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` selects a local staging directory on a cache miss; without it the
SDK reads the installed target package. Both sources use the same verification. The runtime source
revision is checked against its own metadata and need not match the SDK revision. `bun run
build:native-host` stages metadata from release assets; it is not a public entrypoint.

Archive and cache-publication failures surface as `NATIVE_BRIDGE_LIBRARY_MISSING`; startup
cancellation keeps its cancellation status. The local runtime cache is keyed by SDK version, profile,
target, and the library digest.

The public lifecycle uses one class: `Flektor.create({ scope, ...options })` and
`Flektor.connect({ endpoint, scope, ...options })` both return a `Flektor` session. Every session
requires an explicit organization, project, and environment. `app.withScope({ environment })` derives
a narrower project/environment view in the same organization. Local adapters implement the typed port
interfaces and run through an authenticated multiplexed bridge; remote adapters use
`{ remote: { endpoint, token } }`. Unconfigured ports keep the Rust runtime defaults. Pass
`signal` inside `FlektorCreateOptions` to cancel startup; the session waits for managed resources to
roll back before rejecting `create`.

`Flektor.create({ scope: { organization: 'acme', project: 'billing', environment: 'production' }, bootstrap: { project, componentCache, offline } })` passes component bootstrap
outside `hostConfig`. `project` must name an explicit project file; the Host does not search parent
directories. The project's `runtime.profile` selects the matching Core runtime before loading it.
Rust validates and normalizes the shared project contract. The embedded Rust component manager
resolves package versions from the catalog and signed index, verifies artifacts against configured
trust roots, installs the selected target, and launches its sidecars before admitting work. The
TypeScript SDK uses that same path; its npm manifest does not authenticate connector inventory. The
default online mode can prepare missing verified packages during startup. Set `offline: true` to
require prepared lock, cache, and consent state; `flektorctl components prepare` can prepare them
before startup. A missing first-party production trust root fails closed with a typed SDK error.
The connectors that ship with the SDK need no project: select them by name with
`connectors: ['http']`.

Managed Host sections are exported as generated `HostRuntimeOptions`, `HostWorkerOptions`,
`HostDurabilityOptions`, `HostCacheOptions`, `HostCasRetryOptions`, `HostListenerOptions`, `HostSecurityOptions`,
`HostLimitsOptions`, `HostRetentionOptions`, `HostObservabilityOptions`, `HostServerOptions`,
`HostSessionOptions`, `HostAdminOptions`, and `HostCapacityOptions`. The types follow the versioned
[`host-options.schema.json`](../../contracts/1.0.0/schemas/host-options.schema.json); the SDK
checks numeric bounds before startup, and the Host revalidates them, reporting `engine:INVALID_INPUT`
with the field path. `security` accepts only `{}`; `observability` supports `spans.enabled` and
`spans.sampleRateBasisPoints`. Explicit HostOptions override runtime defaults; the
`FLEKTOR_WORKER_CONCURRENCY` environment value applies only when `worker.concurrency` is omitted.

`HostOptions.durability` selects `stateless` (the default) or `postgres` for a local Host. PostgreSQL
is Flektor's only durable backend. The optional `base` (`standard` or `minimal`) and `modules`
fields select [schema modules](../../hosting/postgres.md#schema-modules). The `schedules` module enables
`app.workflows.schedules`. The `promises` module enables durable awakeables and `app.events.promises`,
and also needs `promiseEscrowKey`. Run `flektorctl storage migrate postgres` before startup; the
Rust bridge verifies schema version and checksums without applying migrations. PostgreSQL
connections use a `SecretRef`; the native Host resolves `env:NAME` from the environment and
`file:NAME` under `FLEKTOR_SECRETS_DIR`, or accepts a configured Rust secret resolver. TypeScript
passes the same versioned option to the Rust Host and does not implement a second storage runtime.

The experimental `HostAdminClient` accepts a dedicated administrative endpoint and bearer token.
Its typed `status`, `pause`, `resume`, `drain`, and `receipt` methods call the opt-in gRPC service;
the execution token is not reused. Plain HTTP is limited to loopback endpoints, while remote admin
connections require HTTPS. `Flektor.create` can start that service with the typed `admin` HostOptions
section and exposes the owned client as `session.admin`. `AdminPermission` and
`HOST_ADMIN_OPERATIONS` are generated from the versioned operations catalog.

### Host operator selection

Registered `APP.*` host operators run application-owned handlers through the authenticated
PortBridge. They are not isolated from the embedding application and do not inherit a connector's
egress mediation. Use them for short, application-owned calls only when their end-to-end latency
fits the workflow budget. Configure the tenant operator allow-set explicitly; registration alone
does not authorize a tenant to invoke an operator. Prefer a first-party `service` profile connector
for an operation it provides, especially when the operation needs connector-owned egress, secrets,
or lifecycle controls.

Measure host-operator latency and failures under your expected workload.

The loopback helper blocks private networks by default. A local development fixture can use
`allowPrivateNetworks: true` only with explicit `egressOrigins`.

The SDK requires Node.js 22.13+ or Bun 1.4+. PR CI checks Node.js 22.13.0 and 26.14.0, and Bun
1.4.5 and 1.5.0. `Flektor.create` uses the packaged local engine; `Flektor.connect` attaches to a
remote engine. Durable workflow semantics, persistence, scheduling, retries, replay, fencing, and
activation remain in Rust. The SDK authors JSON and YAML, uses the authenticated engine protocol,
and can host workers or plugin services; it does not implement a separate durable runtime.

The development-only envelope measurement is `bun scripts/bench-envelope.ts`, run from this
directory. It emits schema version 3 JSON for 64 KiB, 512 KiB, and 2 MiB payloads and verifies that
an oversized payload is rejected. The timing covers `encodeEnvelope`; input allocation is excluded,
and `heapUsed` does not include typed-array backing stores when the runtime accounts for them
outside the managed heap. It is a measurement tool, not an SDK entry point or CI latency gate.
Simulation helpers are non-normative test tools. Graph documents reference operators by stable
identity and do not embed provider SDKs, credentials, or connector implementation packages.

The root exports authoring, expressions, structural preflight, and the `Flektor` session class.
Creating a managed session is explicit; importing the package starts no runtime:

```ts
import {
  Flektor,
  Workflow,
  NodeBuilder,
  expr,
  condition,
  preflight,
} from '@flektor-io/sdk';
```

The Code extension is Extended and uses `@flektor-io/sdk/code`. Experimental TypeScript authoring
tools are Incubating and use `@flektor-io/sdk/unstable/authoring`; the `@flektor-io/authoring`
package is a transitional pre-release alias. Incubating entry points have no compatibility promise.

Connect to a remote Rust engine with the same session facade used for a managed local runtime:

```ts
import { Flektor, Workflow } from '@flektor-io/sdk';

const app = await Flektor.connect({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  endpoint: 'https://engine.example',
});
const staging = app.withScope({ environment: 'staging' });
try {
  const workflow = Workflow.create('orders');
  workflow.node('start', 'core.mapping').input({ value: '@event' });
  workflow.entry('start');
  const registration = await staging.register(workflow);
  const result = await staging.run(registration, { id: 42 });
  console.log(result.status, result.output);
} finally {
  await app.close();
}
```

An unconsumed `ExecutionHandle` or `NodeTestHandle` owns its result wait and retained delivery;
close the handle in `finally` when the result is no longer needed. Handle close discards only that
local result and does not cancel the workflow. `Flektor.close()` is idempotent and closes all
session-owned result waits and resources.

Each port contract is imported from the SDK's public entrypoint. Storage, queue, and sink code
implements only the contract it uses; application-specific row and model types remain internal to
the application:

```ts
import { Flektor, Workflow } from '@flektor-io/sdk';
import type {
  AdapterBundle,
  ExecutionRef,
  ExecutionStore,
  HydratedState,
  InvocationReceipt,
  Job,
  JobConsumer,
  JobDelivery,
  JobQueue,
  JsonValue,
  LogRecord,
  LogSink,
  MetricRecord,
  MetricsSink,
  NormalizedTransition,
  PortCallContext,
  PortAdapter,
  PortStreamAdapter,
  StartRequest,
  StateCommit,
  StateDiff,
  StateEntry,
  StateHydration,
  StateKeyPage,
  StateLookup,
  StateMutation,
  StateScope,
  StateStorePort,
  TransitionCommit,
  RuntimeEvent,
  RuntimeEventSink,
} from '@flektor-io/sdk';

class ExampleExecutionStore implements ExecutionStore {
  async load(_context: PortCallContext, _execution: ExecutionRef) {
    return undefined;
  }

  async start(
    _context: PortCallContext,
    request: StartRequest,
  ): Promise<InvocationReceipt> {
    return { execution: request.execution, revision: 0, duplicate: false };
  }

  async commit(
    _context: PortCallContext,
    transition: NormalizedTransition<void>,
  ): Promise<TransitionCommit> {
    return {
      execution: transition.execution,
      revision: transition.expectedRevision + 1,
      duplicate: false,
    };
  }
}

class ExampleStateStore implements StateStorePort {
  async loadState(
    _context: PortCallContext,
    scope: StateScope,
    _hydration: StateHydration,
  ): Promise<HydratedState> {
    return { scope, entries: [], revision: 0 };
  }
  async fetch(
    _context: PortCallContext,
    _scope: StateScope,
    _key: string,
    _revision: number,
  ): Promise<StateLookup> {
    return undefined;
  }
  async get(
    _context: PortCallContext,
    _scope: StateScope,
    _key: string,
  ): Promise<StateLookup> {
    return undefined;
  }
  async diff(
    _context: PortCallContext,
    _scope: StateScope,
    _key: string,
    _candidate: JsonValue,
  ): Promise<StateDiff> {
    return { changed: false, revision: 0 };
  }
  async getMany(
    _context: PortCallContext,
    _scope: StateScope,
    _keys: readonly string[],
  ): Promise<readonly StateEntry[]> {
    return [];
  }
  async listKeys(
    _context: PortCallContext,
    _scope: StateScope,
    _after: string | undefined,
    _limit: number,
  ): Promise<StateKeyPage> {
    return { keys: [] };
  }
  async apply(
    _context: PortCallContext,
    _mutation: StateMutation,
  ): Promise<StateCommit> {
    return { revision: 1, duplicate: false };
  }
}

class ExampleJobQueue implements JobQueue {
  async enqueue(_context: PortCallContext, _job: Job): Promise<void> {}

  async enqueueAfter(
    _context: PortCallContext,
    _job: Job,
    _delayMs: number,
  ): Promise<void> {}
}

class ExampleJobConsumer implements JobConsumer {
  async receiveBatch(
    _context: PortCallContext,
    _limit: number,
  ): Promise<readonly JobDelivery[]> {
    return [];
  }
}

class ConsoleLogs implements LogSink {
  emit(_context: PortCallContext, record: LogRecord): void {
    console.info(record.message, record.fields);
  }
}

class ConsoleMetrics implements MetricsSink {
  emit(_context: PortCallContext, record: MetricRecord): void {
    console.info(record.name, record.value, record.labels);
  }
}

class RuntimeEvents implements RuntimeEventSink {
  emit(_context: PortCallContext, event: RuntimeEvent): void {
    console.info(event.type, event.payload);
  }
}

const genericPort: PortAdapter = {
  invoke: (request) => ({ operation: request.operation, args: request.args }),
};
const streamPort: PortStreamAdapter = {
  async *openStream() {
    yield { ready: true };
  },
};

const adapters: AdapterBundle = {
  persistence: {
    executionStore: new ExampleExecutionStore(),
    stateStore: new ExampleStateStore(),
  },
  queue: {
    jobQueue: new ExampleJobQueue(),
    jobConsumer: new ExampleJobConsumer(),
  },
  observability: {
    logSink: new ConsoleLogs(),
    metricsSink: new ConsoleMetrics(),
    runtimeEventSink: new RuntimeEvents(),
  },
  ports: { custom: genericPort, customStream: streamPort },
};

const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  adapters,
  operators: {
    uppercase: {
      version: '1.0.0',
      manifest: { input: { type: 'string' }, output: { type: 'string' } },
      endpoint: 'https://operators.example/uppercase',
    },
  },
});
const workflow = Workflow.create('orders');
workflow.node('finish', 'core.end').input({ result: { answer: 42 } });
workflow.entry('finish');
const registration = await app.register(workflow);
await app.run(registration, { id: 42 });
await app.close();
```

`ProtocolWorker` in `@flektor-io/sdk` is the generic remote worker (lease, cancellation,
stale-stream, reconnect, and BlobRef). NestJS remains an optional integration. The normative matrix
is in `contracts/1.0.0/sdk-capability-matrix.json`.

The generic SDK serves its local PortBridge through the registrar owned by
`@flektor-io/client`; starting a local Host does not load NestJS. The Connect
service keeps the existing invoke, health, capabilities, stream, and blob
transfer routes, with configured authorization, identity propagation, and
protocol limits. `@flektor-io/nestjs` adapts its handler to the same registrar
and retains its compatibility export from the NestJS subpath. The in-memory
blob transfer store accepts transfers up to 16 MiB, with chunks from 64 KiB to
1 MiB and a 256 KiB default. Sources and tests: `packages/client/src/port-bridge-server.ts`,
`packages/client/src/blob-transfer.ts`, and their `__tests__` modules.

Advanced integrations have explicit entrypoints:

```ts
import { SimulationRuntime } from '@flektor-io/sdk/testing';
import { FlektorEngineClient } from '@flektor-io/sdk/connect';
import { FakeClock } from '@flektor-io/sdk/testing';
```

`SimulationRuntime` is only for deterministic tests and provides no persistence or normative
recovery. `Flektor` is the production runtime facade.

The executable playground is in `examples/playground.ts`. After building the workspace, run
`bun run examples/playground.ts` from `sdk/typescript`; it covers authoring, preflight, simulation,
and remote runtime use.

Semantic validation, authoring canonicalization/digests, `runGraph`, and the local runtime exist
only in `/testing` entrypoints (for example, `@flektor-io/sdk/testing` and the internal
`@flektor-io/core/testing` package). The production path uses builders, structural `preflight`,
remote transport, and workers; Rust remains the normative source of semantics.

After creating a production runtime, `runtime.capabilities()` returns the negotiated contract
version, protocol version, and available capabilities. If the remote engine does not meet the
supported policy, creation fails with the typed `CONTRACT_INCOMPATIBLE` error.

```ts
const runtime = new SimulationRuntime({
  services: {
    'orders.fetch': async (input) => fetchOrder(input),
  },
});

const workflow = Workflow.create('orders').entry('start');
workflow.node('start', 'core.mapping').input({ value: '@event' });
runtime.registerGraph({
  id: 'orders',
  version: '1',
  document: workflow.toJSON(),
  handlers: { 'core.mapping': (input) => input },
});

await runtime.startExecution({
  workflowId: 'orders',
  executionId: 'order-42',
  input: { id: 42 },
});
```

Durable workflows use the `workflow.code` factory and a context limited to durable operations:

```ts
const orders = workflow.code({
  id: 'orders-code',
  version: '1',
  async run(ctx, input) {
    const result = await ctx.call('orders.fetch', input);
    await ctx.state.set('lastResult', result);
    await ctx.sleep(1000);
    return result;
  },
});

runtime.registerCode(orders);
```

The NestJS worker continues to support durable Code→Graph calls through
`context.durable.call(...)`: it suspends the activation and resumes from a JSON, void, or failure
notification, checking replay without emitting `Call` again. The worker delegates activation
recording to the client executor shared with the session-owned Code worker. Unit tests cover the
durable command batch, worker lifecycle, and failed-registration rollback. The local Rust Host
end-to-end test covers Graph→Graph, Code→Code, Graph→Code, Code→Graph, Graph defer→Code, and direct
Code execution; the external tarball smoke runs every shared session scenario through the published ESM entrypoint.

For a remote engine, use `ConnectRpcTransport` and the clients from the
`@flektor-io/sdk/connect` entrypoint.

Managed `Flektor.create({ scope, responseMaxBytes, errorResponseMaxBytes })` accepts an 8 MiB success
response default (range 1–64 MiB) and a 64 KiB error-body default (range 4–256 KiB). Invalid
limits return `engine:INVALID_INPUT`. An oversized successful unary response returns
`RESPONSE_TOO_LARGE`; an oversized non-success body is truncated before parsing, retains its HTTP
status, and does not expose the response payload. SSE remains long-lived with a 1 MiB per-frame
limit. `Flektor.connect` uses the defaults.

The remote transport can enable retries only for unary operations classified by the contract
catalog and writes with an idempotency key. The `ApiKeyAuthProvider` and `OidcPkceAuthProvider`
helpers allow credentials to be rotated once after `UNAUTHENTICATED`:

```ts
import { ApiKeyAuthProvider } from '@flektor-io/sdk/connect';
import { Flektor } from '@flektor-io/sdk';

let apiKey = process.env.FLEKTOR_API_KEY ?? '';
const app = await Flektor.connect({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  endpoint: 'https://engine.example',
  authProvider: new ApiKeyAuthProvider({
    apiKey: () => apiKey,
    rotate: async () => {
      apiKey = await refreshApiKey();
    },
  }),
  retry: { maxAttempts: 3, baseDelayMs: 100, maxDelayMs: 2_000 },
});
try {
  const info = await app.diagnostics.info();
  console.log(info);
} finally {
  await app.close();
}
```

Streams are never retried or replayed automatically. The catalog and its digest are part of
`contracts/1.0.0`; this capability does not change the authoring schema version.

The optional NestJS integration is imported from its subpath:

```ts
import { FlektorModule } from '@flektor-io/sdk/nestjs';
```

NestJS Code workflows can declare their input and output types directly in the decorator and
`WorkflowRunner`:

```ts
import {
  type WorkflowRunContext,
  type WorkflowRunner,
  Workflow,
} from '@flektor-io/sdk/nestjs';
import type { JsonObject } from '@flektor-io/sdk';

interface Input extends JsonObject {
  readonly value: string;
}

interface Output extends JsonObject {
  readonly value: string;
}

@Workflow<Input, Output>({ id: 'typed', version: '1.0.0' })
class TypedWorkflow implements WorkflowRunner<Input, Output> {
  run(_context: WorkflowRunContext, input: Input): Output {
    return { value: input.value.toUpperCase() };
  }
}
```

The generic decorator rejects classes without `run()` or with an incompatible signature. The RPC
boundary still uses `JsonValue`, so inputs received from remote activations must be validated at
runtime.

```ts
import { defineOperator } from '@flektor-io/sdk/plugins';
```

<a id="desarrollo"></a>

## Development

```sh
cd sdk/typescript
bun install --frozen-lockfile
bun run check
```

`@flektor-io/sdk` is the only public TypeScript API package. Target-specific
`@flektor-io/runtime-*` packages carry its native implementation payloads.
`@flektor-io/core`, `@flektor-io/contracts`, `@flektor-io/nestjs`,
`@flektor-io/runtime`, `@flektor-io/wasm`, `@flektor-io/client`,
`@flektor-io/plugin-host`, and `@flektor-io/types` are internal modules or
transitive workspace support.

Production `Flektor.create` composes local ports with the private
`@flektor-io/runtime/adapter-composition` entrypoint. `AdapterComposition` owns cleanup and
`RustPortAdapters` owns the Rust wire mappings; the production import graph does not reach the
simulation runtime or `core/testing`. `SimulationRuntime` and explicitly selected in-memory stores
remain available for testing. The architecture boundary is verified by
`scripts/check-architecture.ts`; adapter and lifecycle behavior is covered by the runtime and SDK
tests.

The public package is built from the contracts and crates in this repository. Native and Wasm
artifacts are internal; the public API does not expose their bindings or require consumers to know
Rust.

Persistence, queue, Connect, Wasm, and Rust process adapters are internal to the package. Users
configure a remote endpoint and, when applicable, their host-injected providers; they do not
configure an alternative executor.

`SimulationRuntime` uses in-memory stores and provides no persistence or recovery. Its results do
not represent normative executions. In remote mode, the Rust engine determines validation,
scheduling, persistence, replay, and lifecycle; TypeScript workers only execute handlers and
translate ports. Internal frames are never part of the public API.

Synchronous authoring preflight, operation JSON Schema checks, strict YAML parse/emit, and
SHA-256 use private Rust Wasm utilities. Semantic definition comparison and bounded decision-table
coverage are owned by the private Rust package at `sdk/wasm-authoring/`. Node loads the generated
utilities through the SDK entrypoints; the binding modules remain internal package files and are
not part of the public API. TypeScript integration tests verify the public behavior.

To regenerate internal artifacts after changing the Rust core:

```sh
cd sdk/typescript
bun run generate:wasm
bun run generate:wasm-kernel
bun run build
npm pack ./packages/sdk
```

The standard check validates the already packaged artifact without regenerating it:

```sh
cd sdk/typescript
bun run check:wasm:package
bun run test:wasm:package
```

## Durable promise callbacks

After validating a third-party callback in the application backend, settle the opaque promise
token through `app.events.promises.resolve` or `reject`, then inspect it with `get`. The SDK
returns a typed receipt and never includes the bearer token in a promise view. Reuse one
idempotency key for retries; the same outcome returns the stored receipt and a different outcome
returns `PROMISE_CONFLICT`. Code handlers create awakeables with
`context.promise.createAwakeable`; the token is delivered only after replay reaches the creation
command, and its TTL is capped at 24 hours.

## Durable schedules

Use `app.workflows.schedules` for typed schedule records, write receipts, manual triggers, and
bounded backfills. See the shared [schedule guide](../schedules.md) for permissions, limits, and
versioned errors. Reuse the same trigger ID and command ID after an uncertain trigger response.

```ts
await app.workflows.schedules.create({
  scheduleId: 'hourly',
  workflow: { id: 'report', version: '1.0.0' },
  spec: { expression: { kind: 'cron', expression: '0 * * * *' } },
});
const receipt = await app.workflows.schedules.trigger('hourly', {
  triggerId: 'manual-1',
});
```

## Batch operations

`app.executions.batch` provides typed `preview`, `apply`, `get`, `pause`, `resume`, and `cancel`
operations for rerun, restart, migration, cancellation, and termination actions. Apply only a current
preview and reuse its digest and the same `commandId` after an uncertain response; retrieve that
command with `get({ commandId })` before retrying.

```ts
const preview = await app.executions.batch.preview({
  selector: {
    workflowId: 'orders',
    pinnedWorkflowVersion: '1.4.0',
    statuses: ['running', 'waiting', 'paused'],
  },
  action: { type: 'migrate', targetVersion: '2.0.0' },
  pageSize: 100,
});
const receipt = await app.executions.batch.apply({
  previewId: preview.previewId,
  previewDigest: preview.previewDigest,
  commandId: 'retire-orders-140',
});
```

The Host requires the scoped `execution.bulk` permission; termination also requires
`execution.terminate`. Results are durable and paginated. Migration previews report counts by plan
class, and item results include migration receipt IDs or blocker details. For uncertain outcomes,
query by the same `commandId` before retrying; see the shared [batch operations
guide](../../docs/operations/batch-recovery.md) for eligibility, retirement, breaker, and Host
restart behavior.

## Error text stability

The stable catalog contract includes `scope`, `code`, `category`, `retryable`, `terminal`,
`pausable`, `since`, and documented `details` keys. SDK behavior uses error identity and
classification; the envelope `message` and catalog `description` and
`recommendedAction` are explanatory text that may change; do not branch on them. Catalog and SDK
error text are English, with no localization planned. Future localized output would use separate
message keys and remain outside the wire contract.

The error tests project every catalog entry through `FlektorError`. The shared facade corpus also
requires `errorProjection` in this lane. Graph preflight uses JSON Pointer paths; the
[diagnostic corpus](../../contracts/1.0.0/fixtures/validation-diagnostics.json) records the cases where
its path format does not yet match Core.
