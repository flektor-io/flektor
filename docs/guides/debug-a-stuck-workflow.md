# Debug a stuck workflow

See the [observability and debugging feature guide](../features/22-observability-and-debugging.md) for trace and retention policies.

Start with read-only diagnosis. Traces combine attempt failures, retry decisions, skipped nodes, compensation links, captured inputs, and timing. The CLI and both SDKs expose traces and readiness explanations.

## Find the execution

List a narrow set of executions with `flektorctl`:

```sh
flektorctl execution list --status RUNNING --limit 50
```

In Rust:

```rust
use flektor_sdk::Flektor;
async fn list_running(app: &Flektor) -> Result<(), Box<dyn std::error::Error>> {
    let page = app.executions().list(serde_json::json!({"statuses":["RUNNING"],"pageSize":50})).await?;
    let _ = page;
    Ok(())
}
```

In TypeScript: `await app.executions.list({ statuses: ['RUNNING'], pageSize: 50 });`

Record the execution ID, run ID, and scope. A stateless managed Host retains terminal executions for five minutes and at most 256 records by default; this in-memory window ends on process restart.

## Read the explanation

Use one CLI command for the combined view, or request the trace alone:

```sh
flektorctl execution explain exec-123
flektorctl execution trace exec-123 --output json
```

Rust:

```rust
use flektor_sdk::{Flektor, SdkExecutionRef};
async fn read_trace(app: &Flektor) -> Result<(), Box<dyn std::error::Error>> {
    let execution = SdkExecutionRef::new("exec-123", "run-0");
    let _ = (app.executions().get(execution.clone()).await?, app.executions().trace(execution).await?);
    Ok(())
}
```

TypeScript: `await app.executions.get(execution);` and `await app.executions.trace(execution);`

Failed-attempt inputs are captured after workflow redaction. Captured inputs and opted-in final outputs share a 256 KiB compact JSON budget; secret references remain unresolved. Follow the [data-handling guide](../operations/data-handling.md) before retaining or sharing a diagnostic artifact.

## Find why a node has not started

```sh
flektorctl execution explain exec-123 --node confirm
```

Rust:

```rust
use flektor_sdk::{Flektor, SdkExecutionRef};
async fn explain_readiness(app: &Flektor) -> Result<(), Box<dyn std::error::Error>> {
    let ready = app.executions().explain_readiness(SdkExecutionRef::new("exec-123", "run-0"), Some("confirm")).await?;
    let _ = ready;
    Ok(())
}
```

TypeScript: `await app.executions.explainReadiness(execution, { node: 'confirm' });`

At the protobuf Control API boundary, use `ControlService.GetExecution`, `ControlService.GetExecutionTrace`, and `ControlService.ExplainReadiness`. The response identifies each incoming condition as satisfied, waiting on an upstream node, or impossible. Check producers and correlation data for events or signals, deadlines for timers, owner and state for gates, Host readiness and worker connectivity for worker leases, and pending executions against Host capacity for queue pressure.

## Correlate exported spans

When span export is enabled with a configured sink, traces and terminal results include the W3C trace ID. Find related executions with:

```sh
flektorctl execution query --trace-id 4bf92f3577b34da6a3ce929d0e0e4736
```

Metrics intentionally omit execution identifiers.

## Apply a control action

Before retrying, pausing, resuming, cancelling, or terminating, inspect the current revision and confirm authorization. Use the expected-revision option, retain the command receipt, then verify state with `flektorctl execution explain` and `timeline`.

For draft revisions, `flektorctl execution node-test` runs an isolated node test. `flektorctl execution export-replay` exports replay material; follow the deployment's data-handling policy before retaining or sharing it. See the [operations runbooks](../operations/runbooks.md).

## Checklist

- Confirm execution scope and Host terminal-history retention.
- Read the execution detail, trace, and node readiness before acting.
- Record the command receipt and verify the resulting state.
