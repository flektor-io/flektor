# Task guides

Choose a guide for the task, then use the linked feature chapter for behavior and API details.

- [Get started](../getting-started/README.md)
- [Understand the architecture in ten minutes](architecture-in-ten-minutes.md)
- [Write and test a workflow](write-and-test-a-workflow.md)
- [Choose how to extend Flektor](choose-an-extension.md)
- [Write a connector](write-a-connector.md)
- [Package a connector as a separate process](package-a-connector.md)
- [Debug an execution](debug-a-stuck-workflow.md)
- [Deploy and operate Flektor](production.md)

## Find a task

| Task | Verified material |
| --- | --- |
| Call an HTTP service | [HTTP connector example](../features/18-05-http.md#usage-example) |
| Retry a failed step | [Retries, backoff, and recovery](../features/09-deterministic-replay-and-durable-execution.md#retries-backoff-and-recovery) |
| Avoid repeating an external change | [Idempotency and side effects](../features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects) |
| Wait for a person to approve | [Supported constructs](../features/07-workflow-definition-and-composition.md#supported-constructs), rows *Human approval* and *Suspension*. There is no built-in approval screen and no step-by-step tutorial yet. |
| Recover a stuck execution | [Debug a stuck workflow](debug-a-stuck-workflow.md) |

The supported SDKs are Rust and TypeScript. Current connector and feature levels are listed in the
[status table](../reference/status.md).
