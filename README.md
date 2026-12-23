# Flektor

Flektor is an embeddable workflow engine for TypeScript and Rust. Register a workflow
once and run it with different inputs. Start in memory for a request or a transformation.
Use PostgreSQL when executions must survive restarts.

**Pre-release · 0.1.0 is a candidate.** The source is public under the [MIT License](LICENSE).
Public packages, signed downloads and their supported targets are pending verification.
Check the [release checklist](docs/releasing/README.md) before relying on registry installs.

## Your first order

The [order workflow](examples/quickstart/workflow.yaml) takes an order ID and returns
its processing status. The [TypeScript example](examples/quickstart/typescript/src/main.ts)
and [Rust guide](docs/getting-started/rust.md) show registration, execution and shutdown.
For order 42 the expected result is

```json
{"orderId":42,"status":"processed"}
```

## Choose a runtime

| Consumer | Start here | Availability |
| --- | --- | --- |
| TypeScript with Bun | [TypeScript quickstart](docs/getting-started/typescript.md#run-it-with-bun) | Primary route. Verified with packed files on Linux x64. The registry package is pending. |
| Node.js with npm | [TypeScript quickstart](docs/getting-started/typescript.md#run-it-with-nodejs) | Verified with packed files on Linux x64. The registry package is pending. |
| Rust | [SDK source](sdk/rust/) | The first release defers crates.io. The registry quickstart requires a published crate. |

To work from this checkout, follow the [local setup guide](docs/development/contributor-path.md).
The [target inventory](sdk/metadata/inventory/native-host-support.json) distinguishes local
release targets from development platforms. A remote client connects to a running Host.

## From a local workflow to production

- **Stateless** keeps execution state in memory. A process restart loses that state.
- **Durable** uses PostgreSQL for recovery. Make external effects idempotent and test restore procedures.
- **Connectors** run as separate components with explicit permissions. For restricted networks,
  [prepare the required components](docs/reference/cli.md#flektorctl-components-prepare)
  and transfer the application dependencies and matching runtime before offline startup.
- **Isolation** requires separate Hosts for mutually untrusted tenants. See the [security policy](SECURITY.md).

## Learn and contribute

- [Understand the architecture in ten minutes](docs/guides/architecture-in-ten-minutes.md)
- [Write and test workflows](docs/guides/write-and-test-a-workflow.md)
- [Add an operation](docs/guides/choose-an-extension.md)
- [Find a guide for a task](docs/guides/index.md)
- [Deploy and operate Flektor](docs/guides/production.md)
- [Contribute to Flektor](docs/development/contributor-path.md)
- [Browse the guides and references](docs/README.md)

[Architecture](ARCHITECTURE.md) · [Glossary](docs/reference/glossary.md) ·
[Versioning policy](docs/reference/versioning-policy.md) ·
[Release checklist](docs/releasing/README.md) · [Security policy](SECURITY.md) · [MIT License](LICENSE)

[Contributing guidelines](CONTRIBUTING.md) · [Release history](CHANGELOG.md) · [Release policy](RELEASE.md) ·
[Pull request template](.github/PULL_REQUEST_TEMPLATE.md)

Issue forms for [bugs](.github/ISSUE_TEMPLATE/bug.yml),
[feature requests](.github/ISSUE_TEMPLATE/feature.yml), and
[configuration questions](.github/ISSUE_TEMPLATE/config.yml).
