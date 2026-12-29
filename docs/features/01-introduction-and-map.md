<a id="introducción-y-mapa-general"></a>
# Introduction and overview

<a id="resumen"></a>
## Summary

Flektor is a Rust workspace for authoring, validating, and running durable workflows. A workflow is
a versioned document of nodes and control-flow `edges`. The model does not choose a database or
provider; the runtime coordinates those effects through ports injected by the Host.

<a id="qué-problema-resuelve"></a>
## Problem solved

It serves processes that need a dependency graph, node states, pauses, resumption, retries, external
effects, and recovery after failures. Core separates deterministic decisions from infrastructure
adapters, enabling replay, remote work, and connectors without introducing a provider client into
the engine.

<a id="ubicación-en-el-proyecto"></a>
## Project map

| Package or area | Source owner | Responsibility |
| --- | --- | --- |
| `flektor-contracts` | `engine/host-api/src/domain` and root contract modules | Canonical workflow model, serialization, errors, and integration ports. |
| `flektor-plugin-sdk` | `plugins/api/src` | Transport-neutral plugin and connector contracts. |
| `flektor-core` | `engine/core/src` | Expressions, authoring validation, planning, built-in operators, and host-free kernel interpretation. |
| `flektor-runtime` | `engine/runtime/src` | Deterministic transitions, lifecycle, queues, replay/restart, registries, and runtime adapters. |
| `flektor-host` | `hosting/src` | Host composition, authenticated transport, plugin hosting, PostgreSQL, and provider support. |
| `flektor-sdk` | `sdk/rust/src` | Curated Rust authoring, session, runtime, and optional integration API. |
| Connectors and infrastructure | `connectors/*`, `infrastructure/*` | Independent connector contracts and concrete external-I/O adapters. |

Dependencies point inward from Host and Runtime to Core, Contracts, and the neutral Plugin SDK.
The Rust SDK composes the six package owners; connectors depend on neutral contracts and do not
depend on engine implementation packages.

<a id="modelo-conceptual"></a>
## Conceptual model

```mermaid
flowchart LR
  D[WorkflowDocument] --> V[Validation and compilation]
  V --> P[Planner]
  P --> R[Runtime: deterministic transition]
  R --> S[ExecutionStore / ports]
  R --> O[Operator or plugin]
  O --> E[External effect injected by the Host]
  S --> R
```

An authoring definition is not an execution: `WorkflowDocument` describes only a graph; Code has
its own definition types in an optional extension. `WorkflowRegistration` binds any artifact to a
scope and version while keeping the artifact type opaque to Core. `DurableExecution` is the
persistable control record; execution maintains an `ExecutionView` and timeline. The database,
scheduler, and network provider remain Host decisions.

<a id="estado-de-la-funcionalidad"></a>
## Feature status

The six Rust packages are ordinary Cargo owners and package directly from their source manifests;
there is no SDK assembler or standalone `flektor-kernel` crate. The optional SDK `kernel` feature
reexports the host-free interpreter owned by `flektor-core`. `flektor-sdk::plugins::api` reexports
the canonical contract owned by `flektor-plugin-sdk`. Other implementation packages remain private
workspace dependencies and are not published as additional Rust products.

<a id="código-fuente-y-referencias"></a>
## Source code and references

- `README.md` and `ARCHITECTURE.md`: purpose, dependencies, and boundaries.
- `engine/README.md`: ownership of each layer.
- `engine/host-api/src/domain/workflow/document/model.rs`: `WorkflowDocument`.
- `engine/host-api/src/durable_record.rs`: `DurableExecution`.
- `engine/runtime/src/engine/`: lifecycle and transitions.
