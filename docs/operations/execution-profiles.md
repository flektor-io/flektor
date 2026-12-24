# Execution profiles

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
the originating Host. With PostgreSQL, any Host can read a stored execution, but only the Host that
accepted the start delivers a result subscription; see
[result subscriptions and replicas](#result-subscriptions-and-replicas). Durable state also does not
make external effects exactly once; use idempotency or reconciliation.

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

### Result subscriptions and replicas

`TakeExecutionResult` uses a reservation registry local to the receiving Host. When a second Host
cannot find the execution, or sees it already terminal, it creates a reservation awaiting a start;
without an activation on that Host, the reservation expires with `NotFound` after the configured
window, five seconds by default. When it sees a running execution, it accepts the subscription
without an expiry, but it never completes it: only the Host that accepted the start watches the
execution for its result. The caller then waits until its own deadline.

Route result subscriptions to the Host responsible for the start. After losing that Host, read the
execution from any Host, or repeat the start with the same idempotency key, which makes the receiving
Host watch it. The [PostgreSQL terminal wakeup test](../../hosting/tests/postgres/postgres_terminal_wakeups.rs)
covers both sides: the starting Host receives a result that another Host produced, and another Host
delivers none, whether the execution is running or finished. The
[Host composition test](../../sdk/rust/tests/host_composition.rs) covers the read and the repeated
start after a restart. See [reservation classification](../../hosting/src/embedded_host/control/migration.rs)
and the [reservation implementation](../../hosting/src/embedded_host/result_reservations.rs).
