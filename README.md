# Flektor

Flektor is a Rust workspace for authoring, validating, and running durable workflows. The Rust
engine owns workflow semantics, deterministic execution, persistence coordination, scheduling, and
recovery. Flektor ships Rust and TypeScript SDKs, is licensed under MIT, and runs a stateless embedded Host in the
consumer process without requiring a separate server.

Connectors, plugins, storage adapters, protocol hosts, and worker transports integrate at explicit
boundaries. The engine does not depend on connector implementations. Six Cargo packages own the
published Rust surface: `flektor-contracts`, `flektor-plugin-sdk`, `flektor-core`,
`flektor-runtime`, `flektor-host`, and the `flektor-sdk` facade. Each package builds and packages
directly from its owning source directory.

## Architecture

```text
flektor-runtime ──> flektor-core ──> flektor-contracts ──> flektor-plugin-sdk
       │                    ▲                ▲
       └────────────────────┴────────────────┘

flektor-host ──> flektor-runtime + flektor-core + flektor-contracts
flektor-sdk ──> flektor-host + flektor-runtime + flektor-core + contracts + plugins
connectors ──> flektor-plugin-sdk (+ flektor-contracts where needed)
```

Read [ARCHITECTURE.md](ARCHITECTURE.md) for crate ownership, allowed dependency direction,
re-exports, and runtime invariants. The repository guidance for contributors and coding agents is
in [AGENTS.md](AGENTS.md).

## Repository map

| Path | Responsibility |
| --- | --- |
| `engine/` | Workflow domain, expressions, ports, application, runtime, adapters, composition |
| `plugins/` | Neutral plugin API, invocation, hosting, package management, Linux sandbox |
| `connectors/` | Independent connector contracts and external-I/O providers |
| `hosting/`, `transport/` | Host composition, authenticated engine protocol, worker streams |
| `infrastructure/` | Storage, secrets, audit, and telemetry implementations |
| `extensions/code/` | Optional Code workflow extension and VM |
| `sdk/rust/`, `sdk/typescript/` | Published Rust and TypeScript SDKs |
| `contracts/1.0.0/` | Versioned schemas, protobufs, and shared fixtures |
| `apps/` | CLI, engine hosts, playground, and benchmarks |
| `scripts/` | Validation, generation, packaging, and profiling entry points |
| `docs/` | User guides, operational guidance, and feature references |

## Quickstart

Use a published SDK to define a workflow, run it in a local Host, and inspect the result:

- [Rust quickstart](docs/getting-started/rust.md)
- [TypeScript quickstart](docs/getting-started/typescript.md)

The Rust API starts with `flektor_sdk::Workflow`:

```rust
use flektor_sdk::Workflow;

let workflow = Workflow::from_json(
    r#"{"apiVersion":"1.0.0","workflow":{"id":"hello","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{}}]}"#,
)?;

assert!(workflow.validate().valid());
println!("{}", workflow.digest());
```

The [Rust SDK guide](sdk/rust/src/README.md) describes authoring, managed Hosts, remote sessions,
plugins, and optional features. The [TypeScript SDK guide](sdk/typescript/README.md) covers the
TypeScript package and its supported runtime.

## Development

Follow the one-page [contributor path](docs/development/contributor-path.md) to set up the tools,
find the owner, and select local validation. Keep typed errors and preserve cancellation, deadlines,
backpressure, idempotency, fencing, and deterministic replay.

Use `./scripts/check.sh env` to inspect required local tools. The pinned development toolchain is
listed in `rust-toolchain.toml`; the Dev Container provides the supported environment. Do not edit
generated files by hand. See [scripts/README.md](scripts/README.md) for generation sources and
commands.

## Documentation and contracts

- [Getting started](docs/getting-started/README.md) and [task guides](docs/guides/index.md) explain
  user workflows.
- [Feature guide](docs/features/README.md) records implemented behavior and its source evidence.
- [Data handling](docs/operations/data-handling.md) covers retention, redaction, and deletion.
- [Versioned API reference](docs/api/README.md) documents published SDK surfaces.
- [Glossary](docs/reference/glossary.md) defines shared architecture and API terms.
- [Versioning policy](docs/reference/versioning-policy.md) defines compatibility after publication.
- [Release checklist](docs/releasing/README.md) covers preparation and publication steps.
- [Release operations](RELEASE.md) and [supply-chain guidance](docs/security/supply-chain.md) cover artifact
  verification and publication controls.
- [Security policy](SECURITY.md) explains private vulnerability reporting.

Repository governance and release records are available in
[CONTRIBUTING.md](CONTRIBUTING.md), [CHANGELOG.md](CHANGELOG.md), [RELEASE.md](RELEASE.md), and
the [pull request template](.github/PULL_REQUEST_TEMPLATE.md). Issue forms are under
[.github/ISSUE_TEMPLATE](.github/ISSUE_TEMPLATE/bug.yml): [bug](.github/ISSUE_TEMPLATE/bug.yml),
[feature](.github/ISSUE_TEMPLATE/feature.yml), and
[configuration](.github/ISSUE_TEMPLATE/config.yml).

Versioned JSON, protobuf, WIT, C ABI, persisted state, canonical digests, generated SDK output, and
published APIs are contract-sensitive. Check their owning source and the relevant compatibility
guidance before changing them.

Flektor and its first-party packages are licensed under the [MIT License](LICENSE).
