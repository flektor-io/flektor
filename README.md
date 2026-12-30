# Flektor

Flektor embeds a workflow engine in TypeScript and Rust applications. Define the steps and their
dependencies, supply the operations that call your services, and let Flektor coordinate parallel
work, retries, approvals, and compensation. Run locally in memory or use PostgreSQL to resume
executions after a process restart.

[Run the order workflow](#get-started) · [How it works](#how-it-works) ·
[Documentation](docs/README.md) · [Contribute](CONTRIBUTING.md)

Install the TypeScript SDK with `npm install @flektor-io/sdk` or the Rust SDK with
`cargo add flektor-sdk`. [Release availability](docs/reference/release-availability.md) lists the
packages and platforms of each version.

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
retries, and shipping failure. An approved order for 1,130 ends with this output:

```json
{ "orderId": "order-42", "total": 1130, "receipt": "pay-31", "tracking": "trk-90" }
```

Choose a path to run Flektor from your own code:

| Path | Start here |
| --- | --- |
| Bun | [Run it with Bun](docs/getting-started/typescript.md#run-it-with-bun) |
| Node.js with npm | [Run it with Node.js](docs/getting-started/typescript.md#run-it-with-nodejs) |
| Rust | [Rust guide](docs/getting-started/rust.md) |

Follow the [order fulfillment walkthrough](examples/order-fulfillment/README.md) to read the graph,
run the TypeScript application, and try recovery with PostgreSQL.

## How it works

The application registers a workflow and supplies its operations. Flektor's Core decides which
nodes are ready, the Runtime runs them and records progress, and the Host supplies storage and
access to operations. The workflow logic is deterministic: Core never touches the network or a disk, so
the same history always leads to the same decision. Plugins add operations that several Hosts can
install as signed packages. The [architecture walkthrough](docs/guides/architecture-in-ten-minutes.md)
follows one order through these layers.

| Mode | Use it for | After a restart |
| --- | --- | --- |
| In memory | Local development, tests, and executions tied to one process | The application starts a new execution |
| PostgreSQL | Long-running workflows, approvals, and crash recovery | A Host can resume from saved progress |

External calls can run again if a process stops before saving their result. Use Flektor's
[effect key](docs/features/09-deterministic-replay-and-durable-execution.md#idempotency-and-side-effects)
as the provider's idempotency key when the provider supports it.

For networks without internet access,
[prepare the required components](docs/reference/cli.md#flektorctl-components-prepare) in advance.

## Learn and contribute

| Goal | Start here |
| --- | --- |
| Build and test a workflow | [Workflow guide](docs/guides/write-and-test-a-workflow.md) |
| Add an operation or integrate a service | [Extension guide](docs/guides/choose-an-extension.md) and [connector inventory](docs/features/18-connectors.md) |
| Deploy and operate Flektor | [Production guide](docs/guides/production.md) |
| Check support in Rust or TypeScript | [Feature status](docs/reference/status.md) and [SDK differences](docs/reference/sdk-differences.md) |
| Make a first contribution | [Contributing guide](CONTRIBUTING.md#make-your-first-contribution) |
| Look up a term | [Glossary](docs/reference/glossary.md) |

See the [documentation index](docs/README.md) for guides, API references, and operational material,
including the [versioning policy](docs/reference/versioning-policy.md) and the
[release checklist](docs/releasing/README.md).
Use [GitHub Issues](https://github.com/flektor-io/flektor/issues/new/choose) for bugs and feature
requests and the [security policy](SECURITY.md) for private reporting. Issues follow the
[bug](.github/ISSUE_TEMPLATE/bug.yml) and [feature](.github/ISSUE_TEMPLATE/feature.yml) forms
([form settings](.github/ISSUE_TEMPLATE/config.yml)), and pull requests use the
[pull request template](.github/PULL_REQUEST_TEMPLATE.md).

[Changelog](CHANGELOG.md) · [Release policy](RELEASE.md) · [Contributing](CONTRIBUTING.md) · [MIT License](LICENSE)
