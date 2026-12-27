# Choose the API for a consumer task

This guide lists the first public route for the tasks that follow a working
[quickstart](../getting-started/README.md), in Rust and in TypeScript. The checks of
[Rust](../../examples/quickstart/rust/tests/consumer_tasks.rs) and
[TypeScript](../../examples/quickstart/typescript/src/consumer-tasks.test.ts) run each route
against the packaged SDK.

## Tasks

`scope` is the organization, project, and environment. Every session needs it.

| Task | Rust | TypeScript |
| --- | --- | --- |
| Parse a workflow without a Host | `Workflow::from_yaml` with the default `authoring` feature | `Workflow.fromYAML` with `@flektor-io/sdk` alone |
| Run in the same process | `Flektor::create(scope)`, `register`, `run` with the `runtime` feature | `Flektor.create({ scope })`, `register`, `run` with the runtime package of the target |
| Connect to a remote Host | `Flektor::connect(connection)` with the `client` feature | `Flektor.connect({ endpoint, token, scope })` with `@flektor-io/sdk` alone |
| Cancel an execution | `start`, then `cancel(reason)` on the handle | `start`, then `cancel(reason)` on the handle |
| Close | `close().await`, which consumes the session | `await close()`, which returns the same outcome when called again |

A managed session gives a remote session its `connection()`. A default TypeScript session already
has one. A default Rust session binds no listener and returns `None`, so build it with
`flektor_sdk::client::SessionTransport::Loopback`. `FlektorError` is in `flektor_sdk::client` too.

<!-- snippet-ignore: fragment of an application; consumer_tasks.rs compiles and runs these calls -->

```rust,ignore
let host = Flektor::builder(scope)
    .transport(SessionTransport::Loopback)
    .build()
    .await?;
let remote = Flektor::connect(host.connection().ok_or("no listener")?).await?;
```

`cancel` does not return the result of the execution. Read the result to confirm the status. The
[delay workflow](../../examples/quickstart/rust/testing-delay-workflow.yaml) waits long enough to try it:

<!-- snippet-ignore: fragment of an application; consumer_tasks.rs compiles and runs these calls -->

```rust,ignore
let execution = app.start(&registration, json!({})).await?;
execution.cancel("not needed").await?;
let status = execution.result().await?.status;
```

These combinations are not supported:

- `Flektor::create` does not exist with the Rust `client` feature alone.
- A local TypeScript session fails with `NATIVE_BRIDGE_LIBRARY_MISSING` without the runtime package.
- A remote session cannot control workflow circuit breakers. Rust returns `CONTRACT_INCOMPATIBLE`.

## Failures

| Failure | What you observe | Is another attempt safe? |
| --- | --- | --- |
| Invalid YAML | Rust returns a `Report` with `invalid_document`. TypeScript throws `Invalid workflow YAML` | Yes, after you fix the document |
| Unknown operation at registration | Code `OPERATOR_UNAVAILABLE`, not retryable | The session stays usable. The same document fails again |
| Cancelled execution | The result has the status `cancelled` | The status is terminal. A new start is a new execution |
| Run and close both fail | The close error replaces the run error, unless you keep both | See below |

In TypeScript, read the `code` of a rejected registration and not its message. The message can report
a transport failure although the Host answered.

## Keep the run error when close also fails

The quickstarts are short on purpose. When `close` fails, their caller observes the close error, and
the error of the run is lost. An application that decides what to do from the run error needs both.

In Rust, keep the two outcomes and combine them with
[`settle`](../../examples/quickstart/rust/src/recovery.rs):

<!-- snippet-ignore: fragment of an application; consumer_tasks.rs compiles and runs the helper -->

```rust,ignore
let run = async {
    let registration = app.register(workflow).await?;
    app.run(&registration, json!({"orderId": 42})).await
}
.await;
let result = settle(run, app.close().await)?;
```

In TypeScript, use
[`runThenClose`](../../examples/quickstart/typescript/src/recovery.ts):

```typescript
const result = await runThenClose(app, async () => {
  const registration = await app.register(workflow);
  return app.run(registration, { orderId: 42 });
});
```

Both return the run error, report the close error, and return the close error when the run succeeds.
A failed close is not retried: Rust consumes the session, and TypeScript keeps the first outcome.

## What close does not report

- A managed Rust session does not return the error of a Host resource that fails to shut down.
  `close` succeeds.
- `Flektor.create` in TypeScript can report the error of an adapter's `close` instead of the error
  that stopped the startup.
