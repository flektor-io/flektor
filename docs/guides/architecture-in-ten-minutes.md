# Flektor architecture in ten minutes

This page follows one order from the application to its result. Read it before
[ARCHITECTURE.md](../../ARCHITECTURE.md), which holds the full rules and source owners.

The order is the quickstart [workflow](../../examples/quickstart/workflow.yaml). Three nodes run in
sequence: `map_order` reads the order ID, `set_status` stores a status, and `finish` returns both.

## The parts

| Part | What it does for the order | What it does not do |
| --- | --- | --- |
| **Application** | Calls the SDK with `{"orderId": 42}` | It does not schedule nodes |
| **SDK** | Builds a session, sends the start, and returns the result | It does not hold workflow rules |
| **Host** | Checks who is calling, finds the registered workflow, and supplies storage and providers | It does not decide which node is next |
| **Runtime** | Moves the execution forward, saves each step, and retries | It does not know which database is used |
| **Core** | Validates the workflow and decides which nodes are ready | It does no network or disk access |
| **Provider** | Performs one external call, for example HTTP | It does not change workflow state |
| **Storage** | Keeps the state in memory or in PostgreSQL | It does not interpret the workflow |

## From order 42 to its result

```text
Application -> SDK -> Host -> Runtime -> Core
                       |        |
                       |        +-> Storage (memory or PostgreSQL)
                       +----------> Provider (only when a node needs one)
```

The same path in words:

1. The application registers the workflow once. Core validates it and prepares its plan.
2. The application calls `run`. The SDK sends the start to the Host.
3. The Host checks the scope and the permission, then asks Runtime to start an execution.
4. Runtime asks Core which node is ready. The answer is `map_order`.
5. Runtime runs the node, saves the new state, and asks Core again. The same happens for
   `set_status` and `finish`. These three nodes are built in, so no provider is called.
6. The execution ends. The Host hands the result to the SDK, which returns
   `{"orderId":42,"status":"processed"}`.

If a node called an HTTP service, step 5 would go through a provider. The Host would check the
destination and the credential before the call.

## If the process stops in the middle

**In memory**, the order is lost. The application must start it again.

**With PostgreSQL**, a Host continues the order from the last saved step. Four words describe how, and
the [glossary](../reference/glossary.md#recovery-concepts) defines them: the *journal* records what
happened, *replay* rebuilds the state from it, a *lease* says who may work on a step for now, and a
*fence* rejects a late result from the previous owner.

One case needs care. A provider may finish its external call just before the process stops, so the
call can happen twice. Send an idempotency key with every external change. See
[idempotency and side effects](../features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects).

## Which setup to choose

| I want to | Choose |
| --- | --- |
| Transform data inside one request | A Host in memory |
| Survive a restart | A Host with PostgreSQL |
| Share one Host between applications | A remote session |
| Run handlers on other machines | Workers connected to a Host |

The [execution profiles](../operations/execution-profiles.md) list the requirements, the recovery, and
the tests of each option.

## Where the code is

| Part | Package | Start reading at |
| --- | --- | --- |
| SDK | `flektor-sdk` | [`session.rs`](../../sdk/rust/src/client/session.rs) |
| Host | `flektor-host` | [`control/execution.rs`](../../hosting/src/embedded_host/control/execution.rs) |
| Runtime | `flektor-runtime` | [`transition.rs`](../../engine/runtime/src/transition.rs) |
| Core | `flektor-core` | [`application/plan`](../../engine/core/src/application/plan/mod.rs) |
| Provider | one package per connector | [`connectors/`](../../connectors/) |
| Storage contract | `flektor-contracts` | [`execution/store.rs`](../../engine/host-api/src/ports/execution/store.rs) |

[Finding an owner](../../ARCHITECTURE.md#finding-an-owner) covers more tasks.
