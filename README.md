# Flektor

Flektor embeds a workflow engine in TypeScript and Rust applications. Define the steps and their
dependencies, supply the operations that call your services, and let Flektor coordinate parallel
work, retries, approvals, and compensation. Run locally in memory or use PostgreSQL to resume
executions after a process restart.

[Run the order workflow](#get-started) · [How it works](#how-it-works) ·
[Documentation](docs/README.md) · [Contribute](CONTRIBUTING.md)

## Get started

The order fulfillment workflow prices an order, reserves stock while scoring risk, and waits for
approval when either the price or risk crosses a threshold. Payment retries on a temporary
failure. If shipping fails after payment, the workflow refunds the charge and releases the stock.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/order-workflow-dark.svg">
  <img src="docs/assets/order-workflow-light.svg" alt="After pricing, stock and risk run in parallel. Expensive or risky orders wait for approval. Payment can retry. A shipping failure triggers a refund and releases stock.">
</picture>

From the repository root, run the Rust SDK scenarios using the [development toolchain](docs/development/README.md).
They exercise the same workflow without a database or payment service.

```sh
cargo test --locked -p flektor-sdk --features testing --test order_fulfillment_example
```

Expect six passing tests covering approval, rejection, high risk, payment retries, exhausted
retries, and shipping failure. Follow the [order fulfillment walkthrough](examples/order-fulfillment/README.md)
to read the graph, run the TypeScript application, and try recovery with PostgreSQL. Check
[release availability](docs/reference/release-availability.md) for registry packages and native builds.

## How it works

The application registers a workflow and supplies its operations. Flektor's Core decides which
nodes are ready, the Runtime runs them and records progress, and the Host supplies storage and
access to operations. The [architecture walkthrough](docs/guides/architecture-in-ten-minutes.md)
follows one order through these layers.

| Mode | Use it for | After a restart |
| --- | --- | --- |
| In memory | Local development, tests, and executions tied to one process | The application starts a new execution |
| PostgreSQL | Long-running workflows, approvals, and crash recovery | A Host can resume from saved progress |

External calls can run again if a process stops before saving their result. Use Flektor's
[effect key](docs/features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects)
as the provider's idempotency key when the provider supports it.

## Learn and contribute

| Goal | Start here |
| --- | --- |
| Build and test a workflow | [Workflow guide](docs/guides/write-and-test-a-workflow.md) |
| Add an operation or integrate a service | [Extension guide](docs/guides/choose-an-extension.md) and [connector inventory](docs/features/18-connectors.md) |
| Deploy and operate Flektor | [Production guide](docs/guides/production.md) |
| Check support in Rust or TypeScript | [Feature status](docs/reference/status.md) and [SDK differences](docs/reference/sdk-differences.md) |
| Make a first contribution | [Contributing guide](CONTRIBUTING.md#make-your-first-contribution) |

See the [documentation index](docs/README.md) for guides, API references, and operational material.
Use [GitHub Issues](https://github.com/flektor-io/flektor/issues/new/choose) for bugs and feature
requests and the [security policy](SECURITY.md) for private reporting.

[Changelog](CHANGELOG.md) · [Release policy](RELEASE.md) · [MIT License](LICENSE)
