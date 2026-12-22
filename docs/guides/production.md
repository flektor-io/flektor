# Production deployment guide

This guide covers Flektor 1.0's stateless and PostgreSQL durable profiles. It documents deployment
requirements and operational boundaries; it does not make an availability, backup, restore, or
exactly-once external-effect guarantee. Flektor 1.0 also publishes no throughput, latency, or
deployment-capacity guarantee. Runtime limits are safety ceilings; the static capacity estimator
does not measure a deployment. PostgreSQL topology and recovery procedures remain the operator's
responsibility.

## Choose an execution profile

| Need | Starting point | Recovery and evidence |
| --- | --- | --- |
| A disposable local workflow | A managed stateless Host. Rust `Flektor::create(scope)` and TypeScript `Flektor.create({ scope })` default to in-process, in-memory execution. | State belongs to that Host and is lost on restart. See the [Rust Host composition test](../../sdk/rust/tests/host_composition.rs) and [TypeScript quickstart](../getting-started/typescript.md). |
| An approval or other wait that must survive a restart | A managed Host configured for PostgreSQL durability, with migrations applied and a secret resolver for its connection. | Recovery depends on the durable store and the operator's backup and restore procedures. The [Host composition test](../../sdk/rust/tests/host_composition.rs) exercises migration and recovery when its PostgreSQL service fixture is enabled. |
| A client for an existing Host | Connect with the SDK's `Flektor::connect` or `Flektor.connect`; the Host determines persistence and operation placement. | Client connection alone does not make the Host durable. See the [TypeScript remote connection example](../../sdk/typescript/README.md). |
| A separate worker fleet | Connect workers to an authenticated Host that exposes a worker endpoint; keep workflow state and scheduling in the Host. | A Rust in-memory session transport exposes no listener: choose loopback or an appropriate Host deployment. See [Host and workers](../features/20-host-workers-and-remote-execution.md). |

Host lifecycle, storage, operation placement, and isolation are separate choices. The Rust managed
builder defaults to `Isolation::InProcess` and `SessionTransport::InMemory`; process isolation uses
a child Host and cannot transfer caller-owned composition or resolvers. TypeScript local creation
uses the native bridge by default. Refer to the [native Host target inventory](../../sdk/metadata/inventory/native-host-support.json)
and the [release checklist](../releasing/README.md) for target and availability evidence.

Do not assume a stateless result can be queried from another Host: its retained state belongs to
the originating Host. For a PostgreSQL deployment, cross-replica result routing must be verified
for the chosen operation and configuration before relying on it. Durable state also does not make
external effects exactly once; use idempotency or reconciliation.

### Configuration and evidence

The rows below describe specific entry points, not every combination of their options. A test path
identifies coverage in the repository; it does not assert that a test ran on the current machine.
For native managed Hosts, use the target inventory linked above; it does not establish that an
artifact is published or validated on every listed target.

| Entry point and owner | Backend and placement | Isolation, requirements and evidence |
| --- | --- | --- |
| Rust SDK `Flektor::create`; `flektor-sdk` | Host and stateless storage in the application process by default. Built-in operations execute under the Host; registered workers and plugins have their own execution boundaries. | Requires the Rust SDK `runtime` feature and an explicit scope. The default in-memory transport binds no listener. [`host_composition.rs`](../../sdk/rust/tests/host_composition.rs) contains a local graph test. |
| TypeScript SDK `Flektor.create`; `@flektor-io/sdk` and the native Host | Host and stateless storage in the application process by default. Application callbacks execute in the application through the PortBridge. | Requires a matching native payload and explicit scope. [`host.conformance.test.ts`](../../sdk/typescript/packages/sdk/src/__tests__/host.conformance.test.ts) covers local and remote sessions when its fixture is available. |
| Managed PostgreSQL Host; SDK and `flektor-host` | PostgreSQL stores durable execution state; the Host coordinates work and storage. | Rust requires the `postgres` feature. TypeScript uses a matching native runtime with PostgreSQL capability. Supply a connection secret and migrate explicitly. The [Rust](../../sdk/rust/tests/host_composition.rs) and [TypeScript](../../sdk/typescript/packages/sdk/src/__tests__/durable-host.conformance.test.ts) recovery fixtures require external services. |
| Managed process isolation; SDK and loopback application | A child Host owns its configured backend; application-owned callbacks may remain in the parent. | Requires the matching engine Host executable. Rust process mode rejects caller-owned Host composition, secret resolvers, and identity verifiers. The [TypeScript process test](../../sdk/typescript/packages/sdk/src/__tests__/host.e2e.test.ts) covers an application callback. |
| Remote session; SDK and an existing Host | The existing Host selects storage and executes or dispatches work. | Requires an endpoint and its authentication; no local Host payload is needed merely to connect. See the [TypeScript remote session test](../../sdk/typescript/packages/sdk/src/__tests__/host.conformance.test.ts). |
| Host-free kernel; `flektor-core` and SDK bindings | Limited host-free interpretation; no Host storage, durable scheduling, or automatic recovery. | Use the Rust `kernel` feature or the TypeScript `@flektor-io/sdk/kernel` entry point. See the [kernel conformance test](../../sdk/rust/tests/kernel_conformance.rs). |

For a local order, the Rust [session](../../sdk/rust/src/client/session.rs) constructs the default
[builder](../../sdk/rust/src/client/builder.rs), whose stateless composition keeps execution data
in memory. TypeScript defaults to a local native Host and passes its options to the same Rust Host;
see the [TypeScript SDK guide](../../sdk/typescript/README.md). For a durable order, the Rust builder
normalizes the selected durability options, resolves the connection secret, and configures the
PostgreSQL adapters through [durability composition](../../sdk/rust/src/host/durability.rs). The
[PostgreSQL Host test](../../sdk/rust/tests/host_composition.rs) checks explicit migration, execution,
and restart recovery. Its service portion requires `FLEKTOR_TEST_SERVICES=1` and Docker. The
TypeScript recovery fixture additionally requires its opt-in environment flag, staged native assets,
and a PostgreSQL connection; without them it is skipped.

The Rust process builder also rejects in-process component bootstrap state and process isolation on
`wasm32`; unsupported combinations produce an error during startup. A PostgreSQL connection without
the required adapter or secret must fail rather than silently falling back to stateless storage.
See the [builder](../../sdk/rust/src/client/builder.rs) and its
[durability tests](../../sdk/rust/src/client/tests.rs).

`TakeExecutionResult` uses a reservation registry local to the receiving Host. When a second Host
cannot find the execution, or sees it already terminal, it creates a reservation awaiting a start;
without an activation on that Host, the reservation expires with `NotFound` after the configured
window, five seconds by default. When it sees a running execution, the local reservation is active;
the existence of shared durable state alone does not prove that this Host will deliver the result.
Route result subscriptions to the Host responsible for the start unless the deployment has verified
the specific cross-replica behavior. The [PostgreSQL terminal wakeup test](../../hosting/tests/postgres/postgres_terminal_wakeups.rs)
covers a result received by the starting Host when another Host finishes the execution; it does not
establish that a result subscription can be moved to another Host. See [reservation classification](../../hosting/src/embedded_host/control/migration.rs)
and the [reservation implementation](../../hosting/src/embedded_host/result_reservations.rs).

## Checklist

- Choose the local in-memory Host or the PostgreSQL durable profile using the requirements below.
- Review [connector and SDK availability](../reference/status.md) before relying on an optional capability.
- Set retention, redaction, and access policies using [data handling](../operations/data-handling.md).
- Use the [debugging guide](debug-a-stuck-workflow.md) for stalled executions and
  [runbooks](../operations/runbooks.md) and [alerts](../operations/alerts.yml) during incidents.

## Stateless deployment checklist

- [ ] Require an authenticator for every non-loopback engine listener. Keep unauthenticated
  listeners loopback-only.
- [ ] Terminate TLS at a trusted external component before traffic reaches a non-loopback engine
  or capability listener. The Flektor gRPC servers do not terminate TLS themselves.
- [ ] Review the configured message, body, concurrency, stream, and execution limits against the
  workload, and keep caller budgets within those limits.
- [ ] Gate traffic on successful startup and dependency health checks. Verify the probe behavior
  supplied by the deployment environment rather than treating process existence as readiness.
- [ ] Configure deployment alerts for listener failures, authentication failures, limit rejections,
  and unhealthy dependencies using the monitoring system available in the deployment.
- [ ] Review [data handling](../operations/data-handling.md) for stateless storage, retention, redaction, and
  purge behavior before selecting the data sent through workflows.

## PostgreSQL durable deployment checklist

- [ ] Use PostgreSQL 16 or later for the `durable-production` profile.
- [ ] Apply the forward-only, checksummed schema migrations explicitly before starting a Host:

  ```sh
  flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL
  flektorctl storage status postgres --connection-ref env:FLEKTOR_DATABASE_URL
  ```

- [ ] Configure a secret resolver for the connection reference. Keep the DSN out of command-line
  arguments, logs, and checked-in configuration.
- [ ] Keep PostgreSQL TLS certificate and hostname verification enabled. `synchronous_commit` is
  on by default; weakening it changes commit durability after server or operating-system failure.
- [ ] Test backups, restore, and failover using the database operator's procedure. Flektor readiness
  checks the existing schema, checksums, required privileges, server capabilities, and the restore
  reconciliation barrier; it does not create the schema or provide database high availability.
- [ ] Configure connector idempotency or reconciliation for external effects. A durable workflow
  does not turn an external provider call into an exactly-once effect.

PostgreSQL is Flektor 1.0's only durable execution backend. See
[Persistence and storage](../features/15-persistence-and-storage.md) for the durable authority,
retention and recovery boundaries, and [Host configuration](../features/21-configuration-and-deployment.md)
for the versioned options, defaults and limits.

See [Security](../features/23-security.md) for listener authentication, TLS boundaries, and
transport limits. The stateless checklist remains applicable to network-facing Hosts and
deployments that do not select PostgreSQL durability.

## Configure a managed Host

Enable the Rust SDK's `postgres` feature to include its PostgreSQL adapter and migration API.
See the [Rust SDK guide](../../sdk/rust/src/README.md) for Host composition.

In TypeScript, pass the PostgreSQL profile to the managed Host:

```typescript
const app = await Flektor.create({
  scope: { organization: 'acme', project: 'quickstart', environment: 'production' },
  durability: {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema: 'flektor',
  },
});
```

Set `FLEKTOR_DATABASE_URL` in the runtime environment. To stage a native runtime archive during a
container build, run `npx flektor runtime prepare --output ./flektor-runtime` and point
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` to that directory. See the
[TypeScript service deployment example](../../examples/deployment/typescript-service/README.md).
