# Feature guide

See [feature status](../reference/status.md) and [SDK differences](../reference/sdk-differences.md)
for availability. The [reference inventory](../reference/README.md) points to configuration, errors,
metrics, CLI and operations details. Read the [compatibility rules](24-versioning-compatibility-and-contracts.md)
before changing a published surface. See the [glossary](../reference/glossary.md) for shared terms.

Permanent documentation and commit messages are written in English.

## Workflow and runtime

| Area | Guide |
| --- | --- |
| Overview and public Rust API | [Introduction](01-introduction-and-map.md), [Rust API](02-rust-fundamentals-and-public-api.md) |
| Values, serialization, and expressions | [Values and expressions](03-values-types-and-serialization.md) |
| Workflows, validation, control flow, and state | [Workflow reference](07-workflow-definition-and-composition.md) |
| Replay, errors, retries, and effects | [Durability and recovery](09-deterministic-replay-and-durable-execution.md), [errors](10-errors-failures-and-classification.md) |
| Cancellation, scheduling, and storage | [Scheduling and cancellation](14-scheduling-and-concurrent-execution.md), [persistence](15-persistence-and-storage.md) |
| Runtime and deployment | [Runtime](16-runtime.md), [engine upgrades](../operations/engine-upgrades.md), [configuration and TypeScript session deadlines](21-configuration-and-deployment.md) |
| Plugins and connectors | [Plugins](17-plugins.md), [connector inventory](18-connectors.md), [Linux plugin sandbox](35-linux-plugin-sandbox.md) |
| Protocols, Hosts, and workers | [Protocols](19-protocols-and-communication.md), [remote execution](20-host-workers-and-remote-execution.md), [HTTP ingress](34-http-ingress.md), [native bridge](33-native-core-bridge.md) |
| Fleet operations | [Batch operations](../operations/batch-recovery.md), [durable schedules](../../sdk/schedules.md) |
| Observability and security | [Observability](22-observability-and-debugging.md), [security](23-security.md) |
| Testing and current limits | [Testing](25-testing-and-validation.md), [limitations and resource policy](28-limitations-and-absent-capabilities.md#resource-and-backlog-policy) |
| Applications and examples | [Use cases and examples](26-use-cases.md), [TypeScript service container](../../examples/deployment/typescript-service/README.md), [local server image](../../examples/deployment/server/README.md) |
| Rust entities and Code extension | [Entities and events](30-entities-events-and-rust-authoring.md), [Code](31-code-extension.md#code-workflow-evolution-and-worker-build-pinning) |
| Audit and Core bridge | [Audit](32-append-only-business-audit.md), [bridge](33-native-core-bridge.md) |

## Connector guides

The supported connector set is listed in [18](18-connectors.md). Current detailed guides cover
[Cache](18-01-cache.md), [Data Validation](18-02-data-validation.md),
[DataFrame](18-03-dataframe.md), [Decision Table](18-04-decision-table.md),
[HTTP](18-05-http.md), [SQL](18-06-sql.md) (PostgreSQL and MySQL providers), [Python/Wasm](18-07-python.md),
[Shell](18-08-shell.md), [Docker](18-09-docker.md), [Kubernetes](18-10-kubernetes.md),
[SSH/SFTP](18-11-ssh-sftp.md), [S3](18-12-s3.md), [Data Plane](18-14-data-plane.md),
[Reconcile](18-15-reconcile.md), and [Messaging](18-18-messaging.md).

## Maintenance

Update the closest feature guide and this index when behavior changes. Permanent documentation and
commit messages stay in English. Remove unsupported claims
and links in the same change. Use source and tests as evidence; do not keep implementation history
in the product guides.
