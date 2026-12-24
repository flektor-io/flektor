# Flektor glossary

This glossary defines terms shared across Flektor's architecture, Rust API, SDKs, and feature
documentation. Package and layer ownership follows [`architecture/layers.toml`](../../architecture/layers.toml)
and the [repository structure map](../../ARCHITECTURE.md).

## Runtime and workflow concepts

| Term | Meaning |
|---|---|
| **Engine** | The normative Rust implementation that validates and plans workflow definitions and coordinates their execution semantics. |
| **Core** | The `flektor-core` package, which owns workflow validation, planning, expressions, and host-free interpretation. Runtime owns durable transitions, journals, replay, scheduling, and activation. |
| **Runtime** | The engine component that advances durable executions, coordinates persistence and effects through ports, and schedules work. A runtime is not a Host or a separate process by definition. |
| **Host** | The in-process lifecycle and composition boundary that configures the engine/runtime with storage, queues, providers, authentication, egress, and deployment policy. A Host can serve local or remote SDK clients. |
| **Worker** | A client that receives an admitted activation from a Host, runs the assigned handler, and reports its result. A Worker does not own durable workflow semantics or persisted state. |
| **Session** | The public SDK facade, named `Flektor`, through which an application creates a managed local Host or connects to a remote engine and uses the same workflow operations. A session is an API object, not a durable execution. |
| **Execution** | One durable instance of a registered workflow, identified within its product scope and advanced through persisted transitions. |
| **Run** | An API operation that starts or resumes workflow execution and returns or exposes its result. In prose, use *execution* for the durable instance and *run* for the operation or API method. |
| **Scope** | The product identity boundary, represented by organization, project, and environment, used to partition workflow and execution data and related authorization. |

## Recovery concepts

These four terms apply to durable executions, which use PostgreSQL.

| Term | Meaning |
|---|---|
| **Journal** | The ordered record of what an execution decided and received. It is kept with the execution state. |
| **Replay** | Rebuilding the state of an execution from its snapshot and journal after a restart. Replay reads recorded results; it does not repeat the external calls that produced them. |
| **Lease** | Permission to work on one activation for a limited time. When it expires, another owner can take the work. |
| **Fence** | A number that identifies the current owner of a piece of work. Storage rejects a result that carries an older one, so a stale owner cannot change the execution. |

## Extension and integration concepts

| Term | Meaning |
|---|---|
| **Module** | In Rust, a source-level namespace. In the workflow extension seam, a format-specific workflow implementation that registers and executes opaque workflow artifacts. Name the context when ambiguity is possible. |
| **Extension** | A workflow-format integration mounted behind the neutral Core extension API. For example, the Code extension owns Code registration and execution; it is distinct from a plugin package. |
| **Service** | A component that exposes or implements a defined protocol boundary, such as an engine transport service or an operator service. A service is not itself a connector contract. |
| **Connector** | A neutral, independently owned operator contract and its deterministic behavior. A connector can be implemented by a Host-side provider and does not make Core depend on external I/O. |
| **Provider** | A concrete Host-side implementation that performs external I/O for a connector or other integration. Provider configuration and credentials belong to the Host composition. |
| **Plugin** | A package conforming to the neutral plugin API and package lifecycle, including verification and installation metadata. Do not use *plugin* as a synonym for connector or workflow extension. |
| **Adapter** | A concrete implementation of a Core port or integration contract, composed by a Host to supply infrastructure behavior. |
| **Port** | A typed boundary through which infrastructure or integration behavior is supplied. Canonical domain and infrastructure ports are owned by Contracts; adapters and providers implement them. |
| **Artifact** | A distributable package file, in the workflow extension seam, opaque bytes registered and executed by an owning module. Use *package artifact* or *workflow artifact* when the context is not clear. |
| **Owner key** | A private registry key that identifies the workflow module responsible for validating and executing an opaque workflow artifact. It is not part of the public `WorkflowRef`. |

## Repository layers

The names below are the canonical layer owners in `architecture/layers.toml`; their source and
package paths are recorded there.

| Layer name | Responsibility |
|---|---|
| `engine_domain` | Workflow and durable-execution entities, invariants, and errors. |
| `engine_expressions` | Deterministic expression parsing, planning, reference discovery, and evaluation. |
| `engine_ports` | Core-owned integration contracts and ports. |
| `engine_application` | Validation, planning, compilation, and operator orchestration. |
| `engine_runtime` | Deterministic execution, persistence coordination, queues, and scheduling. |
| `engine_adapters` | Implementations of Core ports. |
| `engine_composition` | Private Core package composition. |
| `engine_extension_api` | Private, format-neutral seam between Core and workflow extensions. |
| `extensions_code` | Optional Code workflow authoring, contracts, worker adapter, and VM. |
| `plugins_api`, `plugins_runtime`, `plugins_host`, `plugins_manager`, `plugins_sandbox` | Neutral plugin contract and JSON Schema profile, invocation, hosting, package management, and Linux enforcement. |
| `connectors` and `connector_*` | Independent connector contracts; `connector_*_provider` layers own external-I/O implementations. |
| `hosting` | In-process Host lifecycle composition, egress, and provider support. |
| `transport` | Authenticated engine transport and worker streams. |
| `infrastructure` | Concrete storage, secrets, audit, and telemetry implementations. |
| `sdk_rust` | The public Rust SDK facade, compiled as a Cargo package with dependencies on the owner packages. |
| `repository_tools` | Build, generation, validation, and release tooling. |

Use the specific layer name when discussing package ownership. Do not call the Host *the runtime*,
and do not use *Core*, *engine*, and *Host* interchangeably.
