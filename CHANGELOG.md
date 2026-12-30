# Changelog

Release notes are generated from Conventional Commits. Published sections are verified against version tags; an untagged first section is a release candidate.

## 0.1.1

### Highlights

- TypeScript selects the connectors that ship with the SDK by name: `connectors: ['http']`. No version or digest is needed.
- The connector packages of a component project start with the application, and their operators are available.
- A rejected origin or a missing capability keeps its own error code. A missing provider stops the startup and names the package.
- `flektorctl components prepare` no longer hangs at the confirmation. Without a terminal it stops with `COMPONENT_CONSENT_REQUIRED`.
- Rust applications get `ComponentBootstrapOptions` from `flektor_sdk::plugins`.

### Upgrade from 0.1.0

- A `connectorProfile` that pins version `0.1.0` and its digests must be updated, or replaced with names in `connectors`.
- An existing `flektor.lock` and its prepared bundle keep working. Run `flektorctl components prepare` to move to the new packages.

### Fixes

- **fix(release):** run the publication jobs when the builds are reused (#110) (`6d37c69f`)


## 0.1.0

First public release.

### Workflows

- Workflow graphs with dependencies, parallel execution, retries, approvals and compensation.
- A deterministic Core: the same history always leads to the same decision.
- Validation and planning of workflow documents, with deterministic expressions and built-in operators.
- Workflow authoring and testing from TypeScript and Rust, and an optional Code extension.

### Runtime and storage

- In-memory execution for local development, tests and process-bound executions.
- PostgreSQL persistence, so a Host resumes saved executions after a restart.
- Cancellation, scheduling, durable schedules, batch operations and remote workers.

### Connectors and plugins

- First-party connectors: HTTP, S3, SQL, Shell, Docker, Kubernetes, SSH, Python, DataFrame, Data Validation, Decision Table, Reconcile, Messaging, Cache and Data Plane.
- A neutral plugin API and signed plugin packages that Hosts verify before installing.

### Packages

- TypeScript SDK and its native runtime packages.
- Rust crates for contracts, core, runtime, Host, plugin SDK and the SDK facade.
- The `flektorctl` command line tool and native Host archives.

### Support

- Native Host runtime artifacts target `aarch64-apple-darwin`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, `x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`.
- Durable workflow persistence is supported with PostgreSQL.
- Flektor makes no latency, throughput, capacity, or service-level commitment.
