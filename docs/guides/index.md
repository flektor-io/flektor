# Task guides

Choose a guide for the task, then use the linked feature chapter for behavior and API details.

- [Run the order fulfillment workflow](../../examples/order-fulfillment/README.md)
- [Understand the architecture in ten minutes](architecture-in-ten-minutes.md)
- [Write and test a workflow](write-and-test-a-workflow.md)
- [Choose the API for a consumer task](consumer-tasks.md)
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
| Wait for a person to approve | [Order fulfillment](../../examples/order-fulfillment/README.md#read-the-workflow) shows an application publishing an approval event. See [supported constructs](../features/07-workflow-definition-and-composition.md#supported-constructs) for other approval and suspension options. |
| Recover a stuck execution | [Debug a stuck workflow](debug-a-stuck-workflow.md) |

The supported SDKs are Rust and TypeScript. Current connector and feature levels are listed in the
[status table](../reference/status.md).
