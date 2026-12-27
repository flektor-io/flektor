# Quickstarts

Each guide registers and runs the same local, stateless workflow, then closes the session. The
stateless managed Host keeps terminal executions in memory for five minutes and at most 256
executions by default; this short diagnostic window is not durable storage. The matching standalone
projects are under [`examples/quickstart/`](../../examples/quickstart/).

| Language | Guide | Standalone project |
|---|---|---|
| Rust | [Rust quickstart](rust.md) | [Rust example](../../examples/quickstart/rust/) |
| TypeScript | [TypeScript quickstart](typescript.md) | [TypeScript example](../../examples/quickstart/typescript/) |

Both guides use the same [`workflow.yaml`](../../examples/quickstart/workflow.yaml) and expected
result.

To change the size limits of the local Host, read
[requested and effective resource limits](resource-limits.md).
