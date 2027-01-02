# `@flektor-io/sdk`

TypeScript SDK for authoring and running Flektor workflows.

## Security reports

Email vulnerability reports to [flektorsupport@gmail.com](mailto:flektorsupport@gmail.com) with the
subject `Flektor security report`. Please do not disclose vulnerability details in a public issue.

The SDK supports `create/local` through `Flektor.create` and `connect/remote` through `Flektor.connect`.
Both return the same session type. Rust remains the single normative durable runtime for persistence,
scheduling, retries, and replay.

```sh
npm install @flektor-io/sdk
```

The root exports authoring, expressions, validation, and the `Flektor` session
class. Importing it does not start a runtime or load the native bridge:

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

The Code extension is Extended and is imported from `@flektor-io/sdk/code`. Experimental TypeScript
authoring tools are Incubating and live at `@flektor-io/sdk/unstable/authoring`. All SDK exports are
labeled in the versioned [support
inventory](../../../../contracts/1.0.0/sdk-capability-matrix.json).

The `executions` family exposes `signal`, `query`, `update`, and `updateResult`; an
`ExecutionHandle` exposes `signal`, `query`, and `update` for its execution. Signal/update receipts
return the idempotency key sent for admission so callers can reuse it after uncertain delivery.
Queries omit the idempotency key and return the observed execution revision. Message envelopes use
typed SDK structures rather than untyped JSON objects.
The family also exposes `search` and `count` for the optional live execution projection. Search
uses typed filters, order and cursors, and returns projection consistency; it is separate from the
existing messaging `query` method.

## Execution diagnosis

The execution family exposes `trace` and `explainReadiness`; terminal `ExecutionResult` values also
include `traceId` when span export is enabled. For example:

```ts
const execution = { executionId: 'exec-123', runId: 'run-0' };
const detail = await app.executions.get(execution);
const trace = await app.executions.trace(execution);
const readiness = await app.executions.explainReadiness(execution, {
  node: 'confirm',
});
```

Captured failed-attempt inputs are redacted by the workflow policy and share a 256 KiB trace budget
with captured outputs. The stateless managed Host retains terminal executions for five minutes and
at most 256 records by default; process restart loses this in-memory history.

## Execution archive

Managed and remote `Flektor` sessions expose the archive through `app.archive`. It supports export,
purge and blockers, holds and policy, search, history reads and restore. The Host must enable
`retention.archive` and provide artifact storage and business audit.

```ts
import { Flektor, type ArchiveExecution } from '@flektor-io/sdk';

const app = await Flektor.connect({
  endpoint: 'https://engine.example.com',
  scope: { organization: 'acme', project: 'shop', environment: 'production' },
});
const execution: ArchiveExecution = { executionId: 'exec-42', runId: 'run-3' };

try {
  const history = await app.archive.get(execution);
  const page = await app.withScope({ environment: 'staging' }).archive.query({
    workflowId: 'orders',
  });
  console.log(history.info.archiveId, page.executions.length);
} finally {
  await app.close();
}
```

Advanced integrations use explicit subpaths:

```ts
import { Flektor, Workflow } from '@flektor-io/sdk';
import { FlektorEngineClient } from '@flektor-io/sdk/connect';
import type { AdapterBundle, HostOptions } from '@flektor-io/sdk/runtime';
import { Handler, TestSession } from '@flektor-io/sdk/testing';

const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
});
try {
  const workflow = Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: { id: 'orders', entry: ['finish'] },
    nodes: [{ id: 'finish', operation: 'core.end', input: { ok: true } }],
  });
  const registration = await app.register(workflow);
  const result = await app.run(registration, { orderId: 42 });
  console.log(result.status, result.output);
} finally {
  await app.close();
}
```

The root contains the authoring API and `Flektor` session facade. Host configuration, adapter and
port contracts, session operation types, and family classes live under `/runtime`; protocol clients
and worker transports live under `/connect`; plugin definitions live under `/plugins`.

Code authoring is an optional subpath in the same distribution. Graph users can omit it:

```ts
import { Flektor } from '@flektor-io/sdk';
import { defineCodeWorkflow } from '@flektor-io/sdk/code';

const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
});
const definition = defineCodeWorkflow<{ name: string }, { normalized: string }>(
  {
    id: 'normalize',
    inputSchema: {
      type: 'object',
      required: ['name'],
      properties: { name: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['normalized'],
      properties: { normalized: { type: 'string' } },
      additionalProperties: false,
    },
    run: async (_context, input) => ({ normalized: input.name.trim() }),
  },
);
await app.register(definition);
await app.close();
```

A registered TypeScript Code workflow can also be called from a Graph workflow with
`WORKFLOW_CALL`. Declare its input and output schemas and place application-owned I/O in
`CodeContext.boundary`; the [Code extension guide](../../../../docs/features/31-code-extension.md#typescript-host-composition)
covers replay behavior, failure routing, payload limits, and worker timeout capacity.

The subpath owns Code definitions and registration metadata. `app.register(definition)` retains the
callback and starts an SDK-owned activation worker after registration commits; failed registration
rolls back its reservation. Closing the session closes its Code workers. Code loads only when a
definition is registered, so the generic root import does not load Code or NestJS. For remote Code
workflows, set the optional `FlektorConnection.engineEndpoint` if the gRPC worker and extension
endpoint differs from the Connect control `endpoint`.

The SDK tarball includes the profile manifest and declares one exact-version optional runtime package
for each released target. Each target package carries verified Brotli payload files for the runtime,
service, and testing profiles. `Flektor.create` selects the current target's package, verifies its
compressed and uncompressed SHA-256 digests, and loads the Rust Host library inside the consumer
process. Local Host startup needs no network after npm installation. The package also installs the
`flektor` command for preparing runtime assets during image builds. `Flektor.connect` attaches a
session to an existing endpoint. Both methods return the same `Flektor` type. Rust remains the
single normative durable runtime; the SDK does not implement a second engine.
Workflow transitions, persistence, scheduling, retries, replay, fencing, and durable activation
remain in Rust. The runtime verifies the exact
target, SDK/Host version, contract, protocol, source revision, byte length, and SHA-256 before
starting the local runtime. Local or remote port adapters use the authenticated multiplexed bridge;
omitted ports use runtime defaults.

The repository's managed-Host conformance test verifies PostgreSQL recovery through the TypeScript
`Flektor.create` lifecycle. It migrates storage with `flektorctl`, starts a workflow waiting for an
event, closes and reopens the Host, then publishes the event and verifies the same execution
completes. Enable it with `FLEKTOR_RUN_DURABLE_TYPESCRIPT_CONFORMANCE=1`, staged local runtime
assets, and `FLEKTOR_DATABASE_URL` pointing to a disposable PostgreSQL database. TLS verification
uses the configured PostgreSQL certificate settings. Flektor has no SQLite backend.

The six runtime targets and published runtime floors are:

| Target               | Runner baseline     |
| -------------------- | ------------------- |
| macOS ARM64          | macOS 15.0          |
| Linux x86-64 (glibc) | glibc 2.28          |
| Linux ARM64 (glibc)  | glibc 2.28          |
| Linux x86-64 (musl)  | musl 1.x            |
| Linux ARM64 (musl)   | musl 1.x            |
| Windows x86-64       | Windows Server 2025 |

Local Host startup on macOS Intel and Windows ARM64 is unsupported; remote
`Flektor.connect` remains available on those platforms. Windows ARM64 emulation through an x64 Node
process is not a supported configuration. The Windows x64 runtime package requires a build and
installed-package smoke on Windows before release.

The SDK tarball contains the manifest and pins six target-specific runtime packages as exact-version
optional dependencies. A local Host install uses the explicitly configured staging directory when
set, otherwise it resolves the package for the current target and verifies its digests before loading.
There is no network fallback. Remote `Flektor.connect` and root imports do not load a runtime package,
so remote-only installs can use `--omit=optional`. If a local Host package was omitted, install again
without `--omit=optional` or set `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR`. Linux glibc older than 2.28 and
macOS older than 15.0 are rejected before runtime preparation. On Linux, the SDK selects the runtime
package using process architecture, libc, and dynamic loader. The manual release checks both GNU
libraries and process Hosts against glibc 2.28 and smoke-tests each musl package in Alpine.

Both the ESM `import` and CommonJS `require('@flektor-io/sdk')` root entry points are supported.

## Workflow registration and cache capacity

`app.workflows.registerMany(definitions, { concurrency })` registers a set of workflow versions
without stopping at the first failure. It returns one ordered result per input: `registered`,
`already_registered` for identical content, or `failed` with a stable `errorCode`. The default
concurrency is 4; values from 1 to 64 are accepted. Re-registering the same ID and version with
different content fails with `WORKFLOW_REGISTRATION_CONFLICT`.

The workflow compiler and validated-document caches each default to 64 entries and accept 1–4,096.
Set them for the number of distinct versions the process regularly runs, so normal traffic can reuse
compiled and validated definitions:

```ts
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  caches: {
    workflowCompilerCapacity: 256,
    validatedDocumentCapacity: 256,
  },
});
```

If a cache's working set exceeds its capacity, least-recently-used entries are evicted and rebuilt
on demand. This raises CPU use but does not make registration or execution fail. Both capacities
are process-wide, so changing either affects every Host in that process. To apply new values while
running, call `app.admin.applyConfig(command, snapshot)` with
`values.workflowCompilerCapacity` and `values.validatedDocumentCapacity`; this requires Host Admin
to be enabled. The [configuration guide](../../../../docs/features/21-configuration-and-deployment.md#runtime-configuration-registry)
shows the snapshot shape.

The Host's process-local definition registry separately defaults to 4,096 versions and 256 MiB of
canonical JSON. Set `limits.registeredWorkflowVersions` (1–1,000,000),
`limits.registeredDefinitionBytes` (1 MiB–16 GiB), and optionally `limits.registryEviction: 'lru'`
in `Flektor.create` options. LRU can remove only idle dynamic versions; the default `none` rejects
an addition that exceeds a bound. Use `app.workflows.unregister(workflowId, version)` to remove an
idle dynamic version explicitly. Persisted durable registrations remain in storage and can be
reloaded after the process cache evicts them.

For stateless Hosts, `Flektor.create` and `Flektor.connect` accept an optional application-owned
`definitionLoader`. It receives the workflow ID, exact version, scope, and an `AbortSignal`, then
returns the authoring definition and its expected digest. The loader runs once per key for concurrent
starts. Each `start` waiter can set `definitionLoadTimeoutMs` from 1 through 30,000 ms; it defaults
to 30,000 ms and applies only to that wait. The shared load also has a fixed 30-second ceiling from
when its generation starts. A waiter timeout does not stop other waiters; when the last waiter
leaves, the SDK aborts the loader. `timeoutMs` remains the workflow timeout override and is not used
for definition loading. A bad digest, invalid document or registry limit fails the start before
execution.

```ts
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  limits: {
    registeredWorkflowVersions: 1024,
    registeredDefinitionBytes: 64 * 1024 * 1024,
    registryEviction: 'lru',
  },
  definitionLoader: async (workflowId, version, scope, signal) =>
    definitionService.load({ workflowId, version, scope, signal }),
});
```

## Connectors

The connectors `http`, `cache`, `data-validation`, and `decision-table` ship with the SDK. Select them
by name:

```ts
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  connectors: ['http'],
  egressOrigins: ['https://api.github.com'],
});
```

A workflow can then use the operators of the connector, for example `FLEKTOR.HTTP:REQUEST`. The Host
completes the versions and digests of the connectors that it carries. Selecting one also selects the
`service` native profile and grants the permissions that the connector declares. Network access still
needs `egressOrigins`: a connector that calls external services does not start without it.

A connector with connection settings takes an object. Secret values stay in environment variables:

```ts
connectors: [
  {
    name: 'cache',
    settings: {
      bindings: {
        primary: {
          urlHandle: '@secret.REDIS_URL',
          passwordHandle: '@secret.REDIS_PASSWORD',
        },
      },
    },
  },
],
```

Use `connectorProfile` instead only to pin exact versions and digests in the application. The two
options cannot be combined. The other connectors are separate signed packages: declare them in a
[component project](#component-projects).

## Native runtime payloads and cache

The default native profile is `runtime`. Selecting a bundled connector uses `service`. Choose it with `bootstrap: { profile: 'service' }`
or `runtime.profile` in the component project to use in-process HTTP, Redis Cache, Data Validation,
Decision Table, decimal expressions, and OTLP. Prepare the verified offline cache with
`flektor runtime prepare --profile service`. The connector profile selects the providers.
The managed Host configures the collector with `observability.otlp`, including secret references
for headers, a timeout, and the selected traces, metrics, or logs. Linux `service` artifacts use
jemalloc; the bridge identity and managed process readiness report the compiled allocator.

The first `Flektor.create()` loads the selected verified Brotli payload files from the writable
cache, an explicitly configured staging directory, or the installed optional runtime package, then
stores the extracted files under the cache. To prepare them during a container image build, run:

```sh
npx flektor runtime prepare
npx flektor runtime prepare --target x86_64-unknown-linux-gnu --output ./flektor-runtime
```

The first command fills the normal runtime cache. The second writes the verified manifest and
payload layout for the selected target into a staging directory. Setting
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` explicitly selects that directory on a cache miss, including when
`bootstrap.offline` is `true`. If a selected staged payload file is missing or invalid, startup fails
with a typed error rather than falling back to the installed package. Without a staging directory,
the SDK reads its pinned optional runtime package. Both sources work with a cold offline cache and
make no network request. A missing optional runtime package (for example, after installation with
`--omit=optional`) prevents local Host startup; `Flektor.connect` remains available. The staged directory may be read-only; `FLEKTOR_CACHE_DIR` must remain writable so
the SDK can verify and cache the library and process Host.

| Setting                            | Purpose                                                                                                          |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` | Directory containing the staged manifest and its `payload/` files. Explicitly selects this source on cache miss. |
| `FLEKTOR_CACHE_DIR`                | Writable cache root for verified native libraries.                                                               |

Without `FLEKTOR_CACHE_DIR`, the cache root is `%LOCALAPPDATA%\Flektor\Cache` on Windows,
`~/Library/Caches/flektor` on macOS, or `${XDG_CACHE_HOME:-~/.cache}/flektor` on Linux. Runtime
libraries are stored below `native-runtimes/<sdk-version>/runtime/<target>/` under their SHA-256.
Set `bootstrap.offline: true` to require local resolution; a cold cache is satisfied from the selected
staged or installed package payload without a network request. Flektor does not prune old runtime versions automatically.
After stopping all Flektor processes that use a version, an operator may remove that version's
`native-runtimes/<sdk-version>` cache directory.

For an unprivileged container user, make `FLEKTOR_CACHE_DIR` writable by that user. A read-only
root filesystem needs a writable volume or `tmpfs` mounted at the cache directory; the staged
runtime assets may remain read-only. Set `startupTimeoutMs` high enough for local extraction and
Host startup (30 seconds by default, up to 5 minutes). For example:

```ts
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'billing',
    environment: 'production',
  },
  bootstrap: { offline: true },
  startupTimeoutMs: 120_000,
});
```

Payload verification and cache failures are `FlektorError` values with code
`NATIVE_BRIDGE_LIBRARY_MISSING` and category `unavailable`. Its `details.reason` identifies the
cause, including `payload_invalid`, `identity_mismatch`, `cache_unwritable`, and `asset_missing`;
`description` and `recommendedAction` provide explanatory text. The original failure remains
available through `cause`. A Linux host with glibc older than 2.28 or a macOS host older than 15.0
fails before payload preparation with
`NATIVE_BRIDGE_UNSUPPORTED_PLATFORM`; `details.reason` is `glibc_version` or `macos_version`.
Messages include the target and corrective settings but omit local cache paths.

`startupTimeoutMs` defaults to 30 seconds and accepts 1 ms through 5 minutes. Pass `signal` in
`FlektorCreateOptions` to cancel startup; cancellation closes any native listener or bridge already
created before rejecting. `app.close()` is idempotent. It closes managed resources for a local
session and only the client connection for a remote session.

### Component projects

`Flektor.create({ scope: { organization: 'acme', project: 'billing', environment: 'production' }, bootstrap: { project, componentCache, offline } })` passes component bootstrap
outside `hostConfig`. `project` names an explicit component project file; the Host does not search
parent directories. Rust validates and normalizes the project, resolves package versions from its
catalog and signed index, verifies the index and artifacts against configured trust roots, installs
the selected target, and starts its sidecars before admitting work. The TypeScript SDK uses the same
Rust verifier and manager; the npm manifest does not authenticate connector inventory. With the
default `offline: false`, this can download missing verified packages during startup. Set
`offline: true` to require the lock, package cache, and consent state to be prepared already; use
`flektorctl components prepare --project-file <project> --target <target> --bundle <bundle>` to prepare
that state in advance. A missing first-party production trust root fails closed with a typed SDK
error.

A project lists each package by name and version; `flektorctl` records the digests in the lock file.
The native Host provides the external service of `flektor-http`. A package that needs a service or
capability that this Host does not provide stops the startup with an error that names the package
and the capability.

When the selected runtime has a `DraftRevisionSource`, `app.diagnostics.startNodeTestHandle(options)` returns a
`NodeTestHandle` with its execution reference, `status()`, `cancel()`, and one-shot `result()`.
`result()` returns the typed `NodeTestResult`, including failed, cancelled, and timed-out node
outcomes. The lower-level `app.diagnostics.startNodeTest(options)` operation remains available for callers that need the
wire response.
Adapters are grouped by responsibility through `AdapterBundle`: `persistence` contains the
execution and workflow stores, `queue` contains job production and consumption, and
`observability` contains logs, metrics, and runtime event sinks. Each field keeps its own
TypeScript port interface, re-exported from `@flektor-io/sdk` along with its request and record
types. The SDK flattens those groups to the existing port names when it builds the managed runtime
configuration; `ports` accepts the public `PortAdapter` and `PortStreamAdapter` contracts for
custom or low-level ports. Configuring one port in two groups is rejected.

Observability adapters, and any other adapter that does not store workflow state, work on their own:
pass only the ones that you need and the Host keeps its default persistence and queues.

```ts
import { Flektor } from '@flektor-io/sdk';

const app = await Flektor.create({
  scope: { organization: 'acme', project: 'billing', environment: 'test' },
  adapters: {
    observability: {
      runtimeEventSink: {
        emit: (_context, event) => console.log(event),
      },
    },
  },
});
await app.close();
```

The `persistence` and `queue` adapters commit together, so configuring one of them requires all
four and their guarantees in `capabilities`. `logSink` receives what a Code workflow writes with
`context.log('info', 'Order received', { orderId })`, and what a host operator writes with
`context.logger.info('Price computed', { total })`. A `core.log` node writes a record from the
workflow definition, and built-in operations write `debug` records about their decisions. Use
`runtimeEventSink` to follow an execution. A `node_finished` event carries the `input` and `output`
of a node whose `trace` policy captures them; a secret that the workflow does not declare as
sensitive arrives in clear text. Its events arrive in the background, sometimes after the
result, and `close()` waits for them.

Simulation helpers are non-normative test tools and are not a production persistence, replay, or
scheduling profile. Graph documents reference operators by stable identity and do not embed
provider SDKs, credentials, or connector implementation packages.

`HostOptions` uses generated section types (`HostRuntimeOptions`, `HostWorkerOptions`,
`HostQueueOptions`, `HostCacheOptions`, `HostCasRetryOptions`, `HostListenerOptions`, `HostSecurityOptions`,
`HostLimitsOptions`, `HostRetentionOptions`, `HostObservabilityOptions`, `HostServerOptions`, and
`HostSessionOptions`). Their schema keys and numeric bounds are listed in the versioned
[`host-options.schema.json`](https://github.com/flektor-io/flektor/blob/main/contracts/1.0.0/schemas/host-options.schema.json).
Only explicitly provided sections are sent to the Host. Host settings override runtime defaults;
`FLEKTOR_WORKER_CONCURRENCY` applies only when `worker.concurrency` is omitted. `security` accepts
only `{}`, and `observability` supports `spans.enabled` and `spans.sampleRateBasisPoints`.

The public application lifecycle uses one `Flektor` session. `GraphNodeWorker` and `ProtocolWorker` in
`@flektor-io/sdk/connect` provide lower-level activation-worker integration.
`TestSession` runs through the engine-backed native runtime with a manual clock and volatile ports.
It loads the private `testing` Core profile in-process with `koffi`; `Flektor.create` uses the
separate production `runtime` profile. Failures to load the testing profile are typed: `NATIVE_BRIDGE_UNSUPPORTED_PLATFORM`, `NATIVE_BRIDGE_TARGET_UNSUPPORTED`,
`NATIVE_BRIDGE_LIBRARY_MISSING`, `NATIVE_BRIDGE_ABI_INCOMPATIBLE`,
`NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE`. There is no simulator or remote Host fallback.

### Testing workflows

Use `TestSession` from the dedicated testing entrypoint to run the real stateless engine with
deterministic operation replies and a manual clock. It exercises engine retry, control-flow,
compensation, event and human-task behavior. It does not prove durable recovery; use the PostgreSQL
and service-backed suites for that.
Register a TypeScript Code definition with the same `register` method. The callback runs in the test
process through the native session's activation bridge, while Graph calls, replay, and timer state
stay in the engine.

```ts
import assert from 'node:assert/strict';
import { Workflow } from '@flektor-io/sdk';
import { Handler, TestSession } from '@flektor-io/sdk/testing';

const session = await TestSession.start({
  handlers: {
    'FLEKTOR.HTTP:REQUEST': Handler.sequence([
      Handler.fail('HTTP_503'),
      Handler.output({ status: 202 }),
    ]),
  },
});
try {
  const registration = await session.register(
    Workflow.fromYAML(workflowSource),
  );
  const execution = await session.start(registration, { userId: 7 });
  await session.runUntilIdle();
  await session.clock.advanceToNextTimer();
  const result = await execution.result();
  assert.equal(result.status, 'succeeded');
  assert.ok(result.trace);
} finally {
  await session.close();
}
```

`Handler.sequence` scripts replies for real engine activations. Code callbacks use the native
session's activation path and manual clock. `TestClock.advanceToNextTimer()` moves to the earliest
engine timer and drains ready work. Native assets can be cached or supplied through the existing
offline asset directory option.

The optional NestJS integration is available from its dedicated entrypoint:

```ts
import { FlektorModule } from '@flektor-io/sdk/nestjs';
```

Its NestJS, `reflect-metadata`, and RxJS peers are optional and are required only when importing
`/nestjs`; the base runtime does not load them.

Plugin authors use the plugins subpath of the same package:

```ts
import { defineOperator } from '@flektor-io/sdk/plugins';
```
