<a id="catálogo-final-de-funcionalidades"></a>
# Final feature catalog

<a id="resumen"></a>
## Summary

Consolidated inventory of source-backed capabilities. **P** means a published crate; **I** means a
private implementation. “Infrastructure” means a production port/capability/Host is required;
“depends” is not an automatic guarantee.

| Feature | Ring | Category / level | Crate, module, API | Status | P/I | Persistent | Deterministic | Retry / idempotency | Infrastructure | Document / evidence |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| JSON aliases and SHA-256 | Core | value | `types`, `JsonMap`, `sha256_*` | available | P | no | yes | n/a | no | [03](03-values-types-and-serialization.md); `types/src/lib.rs` |
| Plugin package/handler | Core | extension | `plugins`, `ConnectorPackage`, `OperatorHandler` | available | P | no | handler-dependent | depends/user | Host to execute | [17](17-plugins.md); `plugins/api/src/api/neutral.rs` |
| Workflow document | Core | model | `domain::workflow::WorkflowDocument` | available | I | definition | yes | n/a | no | [07](07-workflow-definition-and-composition.md); `document/model.rs` |
| Canonicalization/digest | Core | model | `DocumentHash`, definition | available | I | artifact | yes | n/a | no | [03](03-values-types-and-serialization.md); `document/hash.rs` |
| Offline workflow CLI | Core | operation | `flektorctl workflow digest/explain/diff` | available | I | no | yes | n/a | no | [07](07-workflow-definition-and-composition.md); `cli/commands/workflow.rs` |
| Expressions/references | Core | model | `ExpressionResolver`, `Env`, `ValueExpr` | available | I | no | yes | n/a | no | [expressions](03-values-types-and-serialization.md#expresiones-y-evaluación); `expressions/` |
| MAPPING/SET built-ins | Core | activity | application executors | available | I | outcome | yes | policy | store for durability | [activities](07-workflow-definition-and-composition.md#actividades-y-unidades-de-trabajo); `executors/{mapping,set}.rs` |
| DELAY/WAIT_EVENT | Core | suspension | application executors | available | I | yes | decision: yes | policy | timer/event port | [activities](07-workflow-definition-and-composition.md#actividades-y-unidades-de-trabajo); `delay.rs`, `wait_event.rs` |
| WORKFLOW_CALL/END/STATE/custom | Core | activity | application executors | available | I | depends | depends | policy | registry/ports | [activities](07-workflow-definition-and-composition.md#actividades-y-unidades-de-trabajo) |
| Readiness graph | Core | flow | `ReadinessFormula`, `ReadinessGraph` | available | I | definition | yes | n/a | no | [control flow](07-workflow-definition-and-composition.md#control-de-flujo); `node/readiness.rs` |
| Weighted edges | Core | flow | `to.any` + `weight`, journal `edge.weighted_choice` | available | I | yes | replay: yes | n/a | no | [control flow](07-workflow-definition-and-composition.md#control-de-flujo); `plan/readiness_formula.rs` |
| lets/includes/fragments | Core | authoring | `AuthoringWorkflow` | available | I | definition | yes | n/a | no | [07](07-workflow-definition-and-composition.md); `semantic/authoring.rs` |
| Flow control | Core | flow | concurrency/rate/debounce/singleton | available | I | depends | yes | n/a | port/store | [control flow](07-workflow-definition-and-composition.md#control-de-flujo); `node/flow_control.rs` |
| ForEach/Try/Lock/Signal | Core | control | `ControlPlan` | available | I | yes | controller: yes | policy | control ports | [control flow](07-workflow-definition-and-composition.md#control-de-flujo); `plan/control_flow/` |
| Promise/human task/continue-as-new | Core | control | plan + state + ports | available | I | yes | controller: yes | policy | Host ports | [control flow](07-workflow-definition-and-composition.md#control-de-flujo); `ControlNode::ALL` |
| State/context | Core | execution | snapshot, variables, statuses | available | I | yes | yes | n/a | store | [state](07-workflow-definition-and-composition.md#estado-contexto-y-datos-durante-la-ejecución); `domain/state/` |
| Replay/restart | Core | durability | runtime + replay adapters | available | I | yes | yes | n/a | store | [09](09-deterministic-replay-and-durable-execution.md); `adapters/replay/` |
| Error envelope/classes | Core | error | `CoreError`, `FlektorError`, `ErrorCode` | available | I | serializable | yes | class decides | no | [10](10-errors-failures-and-classification.md); `error/` |
| Retry/backoff | Core | resilience | `RetryPolicy`, runtime retry | available | I | yes with store | yes | yes/user effect | timer/store | [retries](09-deterministic-replay-and-durable-execution.md#retries-backoff-y-recuperación) |
| Idempotency key/fingerprint | Core | identity | domain runtime idempotency | available | I | yes with store | yes | n/a/yes | store | [idempotency](09-deterministic-replay-and-durable-execution.md#idempotencia-y-efectos-secundarios) |
| Scheduler/cron/queues | Core | runtime | `FairScheduler`, `CronExpression` | available | I | depends | decisions: yes | n/a | queue/store | [14](14-scheduling-and-concurrent-execution.md) |
| Persistence/artifacts/snapshots | Core | contracts | `ExecutionStore`, artifact/snapshot ports | available | I | yes | contract: yes | depends | backend | [15](15-persistence-and-storage.md) |
| SQL/incident inspection | Core | operation | `flektorctl inspect` over materialized snapshot | available | I | no | yes | n/a | file/export | [15](15-persistence-and-storage.md); `cli/commands/inspect.rs` |
| Runtime/local runner | Core | runtime | engine, `Runner`, Host facade | available | I | depends | transitions: yes | yes | ports | [16](16-runtime.md) |
| Remote development watch | Core | operation | `DevArgs`, `LocalHostProcess`, JSON watcher | available | I | stateless RAM; durable only through remote PortBridge | validation: yes | idempotent registration | local Host | [20](20-host-workers-and-remote-execution.md); `cli/operations.rs` |
| Sidecar and manager plugins | Core | extension | runtime, Host, manager | available | I | pins/install state | depends | depends | Host/Linux for enforcement | [17](17-plugins.md) |
| Wasm components | Incubating | extension | WIT component runner | unsupported for 1.0 | I | component state | — | — | Wasm runtime | [28](28-limitations-and-absent-capabilities.md) |
| Local plugin tooling | Core | operation | `flektorctl plugin list/inspect/install/run` | available | I | install state | verification: yes | idempotent install | local Host | [17](17-plugins.md); `cli/commands/plugin.rs`, `cli/plugin_registry.rs` |
| HTTP and SQL connectors | Core | connectors | `connectors/{http,sql}` | opt-in | I | output-dependent | no I/O | depends/user | provider/features | [18](18-connectors.md) |
| Python and DataFrame connectors | Incubating | connectors | `connectors/{python,dataframe}` | opt-in | I | output-dependent | no I/O | depends/user | provider/features | [18](18-connectors.md) |
| Cache, validation, and decision connectors | Incubating | connectors | cache/data-validation/decision-table | opt-in | I | provider/cache | validation: yes | cache-dependent | capability/resource | [18](18-connectors.md) |
| Shell and Docker connectors | Incubating | connectors | shell/docker | opt-in | I | output-dependent | no I/O | depends/user | process/socket | [18](18-connectors.md) |
| Kubernetes, SSH, and S3 connectors | Incubating | connectors | feature-gated packages | conditional | I | output-dependent | no I/O | depends/user | Host capability | [18](18-connectors.md) |
| HTTP ingress | Incubating | ingress | `unstable-ingress-http` | opt-in | I | request-dependent | no | n/a | network/auth | [28](28-limitations-and-absent-capabilities.md) |
| Code extension | Extended | extension | Code workflow and worker adapter | available | I | journaled | replay: yes | policy | Wasm VM | [31](31-code-extension.md) |
| TypeScript authoring tools | Incubating | authoring | `@flektor-io/sdk/unstable/authoring` | experimental | P | no | deterministic validation | n/a | application-owned model adapter | [07](07-workflow-definition-and-composition.md#experimental-typescript-authoring-tools) |
| Console, MCP, and SQL introspection | Incubating | operations | unsupported product surfaces | unsupported for 1.0 | — | — | — | — | — | [28](28-limitations-and-absent-capabilities.md) |
| gRPC/protobuf/port bridge | Core | protocol | `flektor-transport` | available | I | wire/store-dependent | transport: no | not implicit | network/auth | [19](19-protocols-and-communication.md) |
| Remote Worker/activations | Core | Host | activation/membership ports | available | I | yes | fencing: yes | delivery-dependent | authority/store | [20](20-host-workers-and-remote-execution.md) |
| Telemetry/redaction | Core | operation | runtime telemetry/policy/sampling cache | available | I | sink-dependent | does not change decisions | n/a | sink | [22](22-observability-and-debugging.md); `runtime/src/telemetry/sampling.rs` |
| Security/egress/secrets | Core | control | identity/auth/egress/secret ports | available | I | metadata: yes | policy: yes | n/a | Host provider | [23](23-security.md) |

<a id="estado-experimental-o-condicional"></a>
## Experimental or conditional status

Kubernetes, SSH, S3, and Vault require features; SQL drivers do as well. DataFrame requires the Host
to implement its capability. Production plugin enforcement depends on Linux. Connectors remain
private even when they contain `pub` items. See [18](18-connectors.md) and
[28](28-limitations-and-absent-capabilities.md).

<a id="funcionalidades-no-disponibles-como-promesa"></a>
## Features not promised

An engine public API outside the SDK, an included database, an included cloud provider, a human
task UI, global exactly-once, and cross-platform production sandboxing are not claimed. References:
[02](02-rust-fundamentals-and-public-api.md), [15](15-persistence-and-storage.md),
[23](23-security.md), [28](28-limitations-and-absent-capabilities.md).
