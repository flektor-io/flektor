# Flektor architecture in ten minutes

This guide follows the [order fulfillment workflow](../../examples/order-fulfillment/README.md)
through Flektor. See [ARCHITECTURE.md](../../ARCHITECTURE.md) for source ownership and dependency rules.

## Follow an order

```text
Application -> SDK -> Host -> Runtime -> Core
                       |        |
                       |        +-> Storage (memory or PostgreSQL)
                       +----------> Application handlers or providers
```

1. The application registers the YAML through the **SDK**. The **Host** handles the application
   scope and makes the application's operations available. **Core** validates the workflow and
   plans its execution.
2. The application calls `start` with an order. The **Runtime** evaluates the price node and records
   its output. Core uses the graph and recorded state to determine that stock reservation and risk
   scoring can run in parallel.
3. The Runtime calls the application's handlers for stock and risk, then follows the conditional
   branch selected from their outputs. For this order, it records a wait for `order.reviewed`.
   The application publishes the decision using the order ID as the correlation key.
4. The Runtime resumes the execution. It retries temporary payment failures and, if shipping
   fails, runs the compensation operations declared by the workflow. The application receives
   the terminal status through the SDK.

Core makes deterministic decisions from workflow state. The Runtime coordinates work and
persistence. Application handlers and providers perform external effects.

## If the process stops during approval

With an in-memory Host, this execution is lost. With PostgreSQL, a Host can rebuild its state from the
journal and continue the saved wait. The persisted reservation and risk results remain available
when the decision arrives. See [recovery concepts](../reference/glossary.md#recovery-concepts) for
journal, replay, leases, and fencing.

A crash can also occur after an external effect succeeds and before Flektor saves the result.
Pass the [effect key](../features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects)
to a provider that supports idempotency so a retry can reuse the original effect.

## Choose a setup

| I want to | Choose |
| --- | --- |
| Run locally or test with scripted replies | An in-memory Host |
| Resume a workflow after a restart | A Host with PostgreSQL |
| Share one Host between applications | A remote session |
| Run handlers on other machines | Workers connected to a Host |

See [production](production.md) to choose and configure a deployment.
