# Write and test a workflow

Use the [order fulfillment walkthrough](../../examples/order-fulfillment/README.md) as a reference
for the graph, application handlers, and tests. For the mechanics of registering a workflow and
closing a session in an external consumer project, see the [SDK setup guides](../getting-started/README.md).

## Steps

1. Choose the [Rust](../getting-started/rust.md) or [TypeScript](../getting-started/typescript.md)
   project setup for your application.
2. Define the workflow graph, entry node, and control-flow edges. Review the
   [workflow reference](../features/07-workflow-definition-and-composition.md) for schema,
   validation, and execution limits.
3. Register the document through the SDK session. Treat the registration as the validated workflow
   identity used by `run` or `start`.
4. Add tests for valid input, invalid documents, terminal output, and external capabilities. Use
   `TestSession` to run the real workflow runtime with mocked operator replies. Advance its manual
   clock to exercise delays and retries, then assert terminal state and trace entries.
5. Run the tested examples with `cargo test --test workflow_testing` for Rust
   or `npm run test` for TypeScript. The repository's external consumer check runs those tests and
   the standard quickstart against the packaged SDK.
6. Use the durable Host and provider contract suites for recovery, persistence, or external
   idempotency claims. A volatile test session does not establish those behaviors.

## Checklist

- [ ] The document passes local parsing and Host registration.
- [ ] The workflow has a bounded input and output shape.
- [ ] Tests assert the expected result, relevant retry attempts, compensation, and trace fields.
- [ ] External effects use declared connector capabilities and Host policy.
- [ ] The application closes its session on success and failure paths.
- [ ] A close error does not replace the error of the run. See
      [keep the run error](consumer-tasks.md#keep-the-run-error-when-close-also-fails).

See [workflow definition](../features/07-workflow-definition-and-composition.md),
[testing and validation](../features/25-testing-and-validation.md), and the
[limitations reference](../features/28-limitations-and-absent-capabilities.md) for the behavior
that the examples do not establish.


## Workflow metrics

A workflow can declare a histogram and select it on a node. This fragment records the amount
from the event and labels it with a bounded value from the node output.

```json
{
  "workflow": {
    "metricsPolicy": {
      "builtIn": { "node.duration": true },
      "metrics": {
        "charge_amount": {
          "kind": "histogram",
          "unit": "By",
          "value": "@event.amount",
          "buckets": [10, 100, 1000],
          "dimensions": {
            "tier": { "from": "@event.tier", "values": ["gold", "silver"] },
            "result": { "from": "@node.charge.output.status", "values": ["accepted", "declined"] }
          }
        }
      }
    }
  },
  "nodes": [
    { "id": "charge", "operation": "SET", "metrics": { "label": "charge", "use": ["charge_amount"] } }
  ]
}
```

With the default prefix, a successful observation can produce
`flektor_wf_charge_amount{workflow_id="billing",node="charge",outcome="succeeded",tier="gold",result="accepted"}`.
Each fixed dimension includes `other` for missing or unlisted values. The Host checks the
worst-case number of series before admission. A limit violation produces
`METRICS_BUDGET_EXCEEDED` with the document path, count, and limit. See
[workflow metric budgets](../features/21-configuration-and-deployment.md#workflow-metric-budgets)
for the defaults and reload behavior.
