# Flektor documentation

Start with [order fulfillment](../examples/order-fulfillment/README.md). One workflow shows parallel
steps, conditional approval, retries, compensation, and recovery after a restart.

| I want to | Follow this path |
| --- | --- |
| Understand Flektor | [Follow an order through the engine](guides/architecture-in-ten-minutes.md) and look up terms in the [glossary](reference/glossary.md) |
| Build a workflow | [Choose a run path](getting-started/README.md), then [write and test a workflow](guides/write-and-test-a-workflow.md) |
| Connect a service | [Choose an extension](guides/choose-an-extension.md), then use the [connector inventory](features/18-connectors.md) or [write a connector](guides/write-a-connector.md) |
| Deploy and operate | [Choose a production setup](guides/production.md), then use the [debugging guide](guides/debug-a-stuck-workflow.md), [runbooks](operations/runbooks.md), and [data handling guide](operations/data-handling.md) |
| Contribute | [Make a first contribution](../CONTRIBUTING.md#make-your-first-contribution), then find the source and checks in the [contributor path](development/contributor-path.md) |

## Look up a detail

- [Task guides](guides/index.md) cover common workflow and operational tasks.
- [Feature guides](features/README.md) explain workflow semantics, execution, storage, and extensibility.
- [Reference inventory](reference/README.md) covers configuration, CLI, operations, errors, and metrics.
  Use [SDK API references](api/README.md), [SDK differences](reference/sdk-differences.md),
  [feature status](reference/status.md), and [release availability](reference/release-availability.md)
  to choose a supported integration.
- [RFCs](rfc/README.md) hold proposals that are not implemented yet.
- [Security](security/plugin-trust-model.md) covers plugin trust and [supply chain](security/supply-chain.md).
  Report vulnerabilities through the [security policy](../SECURITY.md).
- [Engineering architecture](../ARCHITECTURE.md),
  [versioning policy](reference/versioning-policy.md), and the [release checklist](releasing/README.md)
  cover changes to Flektor itself.

## Owns

This directory owns the contributor and user documentation map.

## Depends on

Documentation describes behavior owned by source code and versioned contracts.

## Does not own

This directory does not define runtime behavior or replace the canonical API and contract sources.
