# Feature guide

These guides describe behavior present in the repository. Keep claims tied to source, tests, and
the owning package. Compatibility and validation rules live in [24](24-versioning-compatibility-and-contracts.md)
and [25](25-testing-and-validation.md).

The generated [feature status](../reference/status.md) and [SDK differences](../reference/sdk-differences.md)
pages summarize capability availability from the versioned matrices.
The generated [reference inventory](../reference/README.md) links configuration, error, metrics, CLI,
and operations references to their canonical sources.

Permanent documentation and commit messages are written in English. See the
[glossary](../reference/glossary.md) for shared terms and the root [agent guide](../../AGENTS.md) for
documentation ownership.

## Workflow and runtime

| Area | Guide |
| --- | --- |
| Overview and public Rust API | [Introduction](01-introduction-and-map.md), [Rust API](02-rust-fundamentals-and-public-api.md) |
| Values, serialization, and expressions | [Values and expressions](03-values-types-and-serialization.md) (pinned `$math` 0.2.4 grammar and replay corpus; exact `$decimal`; Tier 1–3 pure operators including stable weighted `$weightedPick`; declared versioned `$call` functions with bounded async Host resolution and replay memos, calendar arithmetic, RFC 3339 instants, ISO 8601 durations, typed durable identifiers, and typed engine-state projections, with IANA 2025b time zones and generated cost and output bounds) |
| Workflows, validation, control flow, and state | [Workflow reference](07-workflow-definition-and-composition.md) (structural, catalog, and offline semantic validation from Rust, TypeScript, and CLI; opt-in versioned workflow guardrails, strict null comparison, decision contracts, recorded suppressions, classified-data flow checks, and bounded offline decision-table coverage; semantic definition diffs with compatibility classes and default value redaction; semantic graph compaction warnings with per-code suppression; node result-cache policy with journaled hits; stable weighted version routers, best-effort detached shadow calls, and same-Host child completion notification; long durable timers, error-filtered failure paths, bounded `while`, execution deadlines, timed-out wait outcomes, experimental authoring tools with a local two-model baseline and no pass-rate gate, and the host-free `kernel.v1` interpreter with application-owned external calls and synchronous `$call` functions) |
| Replay, errors, retries, and effects | [Durability and recovery](09-deterministic-replay-and-durable-execution.md) (stateless current-view results, durable replay, incremental append, replay-hash compatibility, typed node-status authority, and stable effect keys), [errors](10-errors-failures-and-classification.md) |
| Cancellation, scheduling, and storage | [Scheduling and cancellation](14-scheduling-and-concurrent-execution.md) (fair volatile execution scheduling, executor permits released during declared external capability waits, and completion notification for local synchronous workflow calls), [persistence](15-persistence-and-storage.md) (typed durable identifiers and state projections, stateless history availability, timeline cap, durable backlog pressure, batch PostgreSQL outbox leases, recoverable S3 blob references, and artifact transfer waits) |
| Runtime and deployment | [Runtime](16-runtime.md) (per-execution stateless view locks, shared immutable execution payloads, append-only Code journals, indexed in-memory timers, journaled node-cache hits, expression-function results, and workflow circuit-breaker admissions, plus entity commands), [engine upgrades](../operations/engine-upgrades.md), [configuration](21-configuration-and-deployment.md) (typed environment inputs at SDK composition roots, per-Host engine identity options, bounded workflow definition count and bytes with optional LRU eviction, application-owned on-demand definition loading, TypeScript workflow registration batches, cache sizing, offline startup from embedded or explicitly staged native assets, memory-derived retained-payload defaults, bounded stateless starts, application readiness probes, and selection of the native service runtime with OTLP) |

## Integrations and operations

| Area | Guide |
| --- | --- |
| Plugins and connectors | [Plugins](17-plugins.md) (verified sidecars, trusted in-process TypeScript host operators over PortBridge, and typed Rust operators with opt-in schema derivation), [connector inventory](18-connectors.md), [Linux plugin sandbox](35-linux-plugin-sandbox.md) |
| Protocols, Hosts, and workers | [Protocols](19-protocols-and-communication.md) (canonical Connect JSON and paged timelines), [remote execution](20-host-workers-and-remote-execution.md), [HTTP ingress](34-http-ingress.md), [native bridge](33-native-core-bridge.md) (managed Host lifecycle and host-free Core kernel feature) |
| Fleet operations | [Batch operations](../operations/batch-recovery.md) (pinned-version migration, cancellation, and termination), [durable schedules](../../sdk/schedules.md) (version and tag targets) |
| Observability and security | [Observability](22-observability-and-debugging.md) (execution diagnosis, bounded stateless terminal retention, typed per-node trace capture with masking and projection, bounded workflow-defined metrics, trace correlation and attribute policy, status freshness, and fail-closed stateless execution audit), [security](23-security.md) (explicit organization/project/environment scope, scope-bound Control credentials, per-operation grants, per-organization operator allow-sets and egress policy, private sidecar roots, Linux isolated sidecars in user/network namespaces with UID-checked Unix channels; GitHub body-digest replay identity and required event shapes with receipt-retention bounds; trusted-operator Host boundary) |
| Testing and current limits | [Testing](25-testing-and-validation.md) (engine-backed `TestSession`, manual time, handlers, and redelivery), [limitations and resource policy](28-limitations-and-absent-capabilities.md#resource-and-backlog-policy) (scope-bound Control authorization, per-organization quotas and usage, operator allow-sets and egress policies, environment secret allowlists, audited tenant offboarding, retained-payload admission bound, and opt-in process-isolated managed Hosts) |
| Applications and examples | [Use cases and examples](26-use-cases.md), [TypeScript service container](../../examples/deployment/typescript-service/README.md) |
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

The Messaging guide covers Kafka, AMQP 0-9-1, and SQS providers, bounded ordered batch publish,
partition selection, DNS egress pinning, process-local consume leases, provider-specific limits, and
opt-in S3-compatible claim-check storage with bounded resolution and digest verification.

The Cache guide covers the explicit Cache connector and node result-cache policy, plus opt-in Redis
standalone and Cluster topologies, including per-node egress authorization and address pinning,
atomic counters, conditional writes, bounded batches, TTL operations, namespace invalidation, and
opt-in negative/stale cache-aside windows.

The HTTP guide covers bounded JSON/text/form/multipart/base64 requests, typed JSON/text/bytes/artifact
responses, secret-handle authentication including cached token exchange, Host-authorized redirects,
bounded same-origin pagination, retry hints, and per-destination limits.

The Data Validation guide covers the shared JSON Schema profile's `date`, `uuid`, `email`, `ipv4`,
and `ipv6` formats plus explicit conversion before validation.

The Decision Table guide covers multi-operator cells, negation, rule alternatives, and typed array
membership while preserving deterministic asset evaluation.

## Legacy feature paths

Legacy filenames remain available as compatibility pages. They link to the current English slug and
preserve every previous heading anchor.

<!-- BEGIN GENERATED LEGACY FEATURE SLUGS -->

| Legacy path | Current guide |
| --- | --- |
| [`01-introduccion-y-mapa.md`](01-introduccion-y-mapa.md) | [01-introduction-and-map.md](01-introduction-and-map.md) |
| [`02-fundamentos-rust-y-api-publica.md`](02-fundamentos-rust-y-api-publica.md) | [02-rust-fundamentals-and-public-api.md](02-rust-fundamentals-and-public-api.md) |
| [`03-valores-tipos-y-serializacion.md`](03-valores-tipos-y-serializacion.md) | [03-values-types-and-serialization.md](03-values-types-and-serialization.md) |
| [`07-definicion-y-composicion-de-workflows.md`](07-definicion-y-composicion-de-workflows.md) | [07-workflow-definition-and-composition.md](07-workflow-definition-and-composition.md) |
| [`09-determinismo-replay-y-durabilidad.md`](09-determinismo-replay-y-durabilidad.md) | [09-deterministic-replay-and-durable-execution.md](09-deterministic-replay-and-durable-execution.md) |
| [`10-errores-fallos-y-clasificacion.md`](10-errores-fallos-y-clasificacion.md) | [10-errors-failures-and-classification.md](10-errors-failures-and-classification.md) |
| [`14-scheduling-y-ejecucion-concurrente.md`](14-scheduling-y-ejecucion-concurrente.md) | [14-scheduling-and-concurrent-execution.md](14-scheduling-and-concurrent-execution.md) |
| [`15-persistencia-y-almacenamiento.md`](15-persistencia-y-almacenamiento.md) | [15-persistence-and-storage.md](15-persistence-and-storage.md) |
| [`18-02-validacion-de-datos.md`](18-02-validacion-de-datos.md) | [18-02-data-validation.md](18-02-data-validation.md) |
| [`18-04-tabla-de-decision.md`](18-04-tabla-de-decision.md) | [18-04-decision-table.md](18-04-decision-table.md) |
| [`18-conectores.md`](18-conectores.md) | [18-connectors.md](18-connectors.md) |
| [`19-protocolos-y-comunicacion.md`](19-protocolos-y-comunicacion.md) | [19-protocols-and-communication.md](19-protocols-and-communication.md) |
| [`20-host-workers-y-ejecucion-remota.md`](20-host-workers-y-ejecucion-remota.md) | [20-host-workers-and-remote-execution.md](20-host-workers-and-remote-execution.md) |
| [`21-configuracion-y-despliegue.md`](21-configuracion-y-despliegue.md) | [21-configuration-and-deployment.md](21-configuration-and-deployment.md) |
| [`22-observabilidad-y-debugging.md`](22-observabilidad-y-debugging.md) | [22-observability-and-debugging.md](22-observability-and-debugging.md) |
| [`23-seguridad.md`](23-seguridad.md) | [23-security.md](23-security.md) |
| [`24-compatibilidad-versionado-y-contratos.md`](24-compatibilidad-versionado-y-contratos.md) | [24-versioning-compatibility-and-contracts.md](24-versioning-compatibility-and-contracts.md) |
| [`25-testing-y-validacion.md`](25-testing-y-validacion.md) | [25-testing-and-validation.md](25-testing-and-validation.md) |
| [`26-casos-de-uso.md`](26-casos-de-uso.md) | [26-use-cases.md](26-use-cases.md) |
| [`28-limitaciones-y-funcionalidades-ausentes.md`](28-limitaciones-y-funcionalidades-ausentes.md) | [28-limitations-and-absent-capabilities.md](28-limitations-and-absent-capabilities.md) |
| [`29-catalogo-final-de-funcionalidades.md`](29-catalogo-final-de-funcionalidades.md) | [29-final-feature-catalog.md](29-final-feature-catalog.md) |
| [`30-entidades-eventos-y-authoring-rust.md`](30-entidades-eventos-y-authoring-rust.md) | [30-entities-events-and-rust-authoring.md](30-entities-events-and-rust-authoring.md) |
| [`32-auditoria-de-negocio-append-only.md`](32-auditoria-de-negocio-append-only.md) | [32-append-only-business-audit.md](32-append-only-business-audit.md) |
| [`33-bridge-nativo-del-core.md`](33-bridge-nativo-del-core.md) | [33-native-core-bridge.md](33-native-core-bridge.md) |
<!-- END GENERATED LEGACY FEATURE SLUGS -->

## Maintenance

Update the closest feature guide and this index when behavior changes. Permanent documentation and
commit messages stay in English. Remove unsupported claims
and links in the same change. Use source and tests as evidence; do not keep implementation history
in the product guides.
