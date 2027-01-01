# Changelog

Release notes are generated from Conventional Commits. Published sections are verified against version tags; an untagged first section is a release candidate.

## 0.1.3

### Highlights

- The adapters of the adapter RFCs become selectable from the SDKs.
- `flektorctl` can be installed from crates.io as `flektor-cli` and from npm as `@flektor-io/cli`.
- A new `ListHumanTasks` operation, in the SDKs and in `flektorctl execution tasks`, lists the human tasks of an execution.
- The execution archive is available through `app.archive` and `session.archive()`: export, search, read, restore, holds, scope policy, and purge.
- A Host with `retention.archive.enabled` now needs the `retention` and `artifacts` modules, S3 artifacts, and business audit, and does not start without them. Before, the setting had no effect.
- The PostgreSQL `batch` module is connected: a Host that selects it previews, applies, pauses, resumes, and cancels batch operations.
- The Rust SDK reads the counters of a batch preview and of a batch, which it could not decode before.
- The execution search indexer no longer stops for good when it conflicts with a concurrent commit.
- This patch release is an exception to the versioning policy: it adds capabilities and it changes some public Rust and TypeScript types.

### Fixes

- A provider registered with `HostComposition::register_connector_provider` now serves the external packages of a component project, without a connector profile. Before, the Host ignored it.
- The `flektor-http` package of the GitHub release makes its own requests when the application registers no provider, so a Rust application needs no other crate. The Host still enforces the egress policy. Requests with secret handles still need a provider of the application.

### Breaking changes in the Rust API

- `flektor-contracts`: `AuthorizationPermission` has a new variant, `AuditRead`. A `match` without a wildcard arm needs a new arm.
- `flektor-contracts`: `AdminOperationKind` has a new variant, `ListQuarantined`, and `RuntimePort` has a new variant, `Quarantine`. A `match` without a wildcard arm needs a new arm.
- `flektor-contracts`: `RuntimePorts` has a new field, `quarantine`. A struct literal must set it or end with `..Default::default()`.
- `flektor-contracts`: the array lengths of `AdminOperationKind::ALL` and `HOST_ADMIN_OPERATIONS` grow. Code that writes the length in a type must change it.
- `flektor-host`: `S3ServerSideEncryption` has a new variant, `AwsKms`, and `S3Options` has a new field, `kms_key_id`. Add the match arm, and set the field to `None` to keep the earlier behavior.
- `flektor-host`: `PluginActivationError` and `SidecarLaunchError` have a new variant, `CapabilityProvider`. A `match` without a wildcard arm needs a new arm.

### Breaking changes in the TypeScript API

- `RuntimeEvent` now describes what the engine sends. `type`, `payload` and `timestamp` are gone. Read `eventType` in place of `type`, `attributes` in place of `payload`, and `occurredAt`, an RFC 3339 string, in place of `timestamp`. A `RuntimeEventSink` that reads the earlier fields no longer compiles.

### Changes in log behavior

- Built-in operators now write `debug` records, so a configured log sink, including the default standard-error sink, receives them. To filter them, set `observability.minimumLogLevel` to `INFO` in the runtime configuration.
- Records of a host operator now follow that minimum level and the redaction of the workflow.

### Upgrade from 0.1.x

- A Host with a new contract digest still completes `Negotiate` with a 0.1.1 peer. The durable worker activation stream requires the exact digest, so replace those workers as the worker rollout guide describes.

### Features

- **feat:** compose the S3 execution archive in the Host (#144) (`3d247510`)
- **feat:** connect the batch module and list human tasks (#138) (`f84f38b8`)
- **feat:** ship the adapter RFCs in 0.1.3 (#137) (`6960c16c`)

### Fixes

- **fix(release):** update the third-party notices of the TypeScript SDK (#153) (`0ea22bcc`)
- **fix(sdk):** run HTTP connector packages in Rust applications (#143) (`1362297b`)

### CI

- **ci(release):** fetch crates before the offline tarball check (#136) (`789edca5`)

### Maintenance

- **chore(release):** regenerate the 0.1.3 changelog (#147) (`1cbc873a`)
- **chore(release):** prepare 0.1.3 (#145) (`53c06337`)


## 0.1.2

### Highlights

- One adapter works on its own. A log sink, a secret store, or any other adapter that stores no workflow state no longer replaces the persistence and queues of the Host.
- `adapters.observability.logSink` receives records: `context.log` in Code workflows and the new `context.logger` in host operators.
- Hosts that start at the same time can share one component cache.
- `flektorctl components prepare` names the permissions that the project lacks and the values to add.
- A connector whose provider the Host does not have names its package. A Reconcile rule without `equals` or `tolerance` fails with `FLEKTOR.RECONCILE.INVALID_RULE`.

### Upgrade from 0.1.1

- A `connectorProfile` that pins version `0.1.1` must be updated, or replaced with names in `connectors`.
- `HostOperatorContext` has a new `logger` field. Code that builds this context by hand, such as a unit test, must add it.
- An existing `flektor.lock` and its prepared bundle keep working. Run `flektorctl components prepare` to move to the new packages.

### Features

- **feat(sdk):** deliver logs to the log sink and use adapters on their own (#116) (`5ab71c67`)

### Fixes

- **fix(release):** validate a tag with the size limits of main (#113) (`e6ef71c4`)

### Documentation

- **docs(rfc):** propose adapter exposure through the SDKs (#114) (`c57d2de3`)

### CI

- **ci(validation):** reuse builds and streamline release checks (#112) (`135bc7aa`)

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
