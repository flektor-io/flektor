# Simplification and extension opportunities

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. Evidence labels: **[M]** measured here,
**[V]** verified by reading source, **[D]** documented in the repository, **[J]** judgment.

## Summary

Flektor's breadth is its main asset and its main liability. In about 388,000 production lines of
Rust it ships a graph workflow language, a code-first workflow extension, entities, schedules,
batch fleet operations, workflow migration, operational multi-tenancy, business and execution
audit, signed and sandboxed plugins, fifteen connectors, an HTTP ingress, a gRPC and Connect
protocol, remote workers, a CLI, two SDKs, and LLM authoring tools [M] [D]. The visible history shows
one maintainer [M].

The highest-leverage simplification is therefore not a code refactor but a **scope decision**: name
a small core that carries the compatibility promise and let the rest evolve on its own cadence.
The code-level simplifications below make that core cheaper to change. The extensions that would
most increase adoption are an embedded durable backend, an in-process transport, and typed operator
authoring; all three fit the existing architecture.

## Simplification

### SI-01: Define a supported core and an incubating ring [J]

| Ring | Suggested content | Promise |
| --- | --- | --- |
| Core | Graph documents, validation and digests, expressions, stateless runtime, PostgreSQL durability, plugin SDK, Rust SDK session, TypeScript client | Semver and contract compatibility |
| Extended | Code extension, remote workers, schedules, batch operations, migrations, tenancy controls, audit | Compatible within a minor series, documented limits |
| Incubating | Connectors beyond HTTP and SQL, HTTP ingress, console, authoring tools, Wasm components | No compatibility promise; may move or be removed |

Incubating packages could live behind `unstable-*` features or in a separate repository with its own
release cadence. The current feature guide already marks several of these as unsupported or
internal for 1.0 ([limitations](../../features/28-limitations-and-absent-capabilities.md)); the
proposal makes that boundary structural instead of editorial.

### SI-02: One packaging model [V] [J]

Replace the dual system (Cargo packages plus source owners compiled through `#[path]` and
`include!`, folded by the assembler) with one of:

- **Fewer real crates.** Publish about five crates (`flektor-contracts`, `flektor-core`,
  `flektor-host`, `flektor-sdk`, `flektor-plugin-sdk`) as ordinary Cargo packages and merge the
  private packages into them. No assembler, no hidden bridges, parallel compilation for consumers.
- **Assembler, more outputs.** Keep the assembler but emit the same three to five crates instead of
  one, so consumers compile in parallel and authoring-only users skip the Host.

Either option retires most of the 29 hidden bridges and the `domain`/`ports` facade crates. The
first option also removes about 5,800 lines of assembler code and its coverage gate.

### SI-03: Fewer, coarser features [V]

The development SDK has 54 features and the published one 24. Group them into profiles that match
user intent, for example `authoring` (default), `runtime`, `server`, `postgres`, `code`, `plugins`,
and `testing`, and gate connectors behind `connector-*`. Verify profiles with a bounded
`cargo hack --each-feature` run on the assembled crate with `-D warnings`.

### SI-04: Typed state instead of a JSON side model [V]

`ExecutionView.state` is a JSON object that stores statuses, claims, saga steps, subscriptions,
promises, extension state, and lifecycle markers alongside typed fields that already hold some of
the same facts ([performance PA-03](performance-and-algorithms.md)). Moving each key to a typed field
removes a second source of truth, the silent `unwrap_or_default()` on status decoding, and O(N)
parsing on every completion. Persisted JSON can keep its shape through serde attributes.

### SI-05: Typed identifiers and control payloads [V]

Use validated newtypes for identifiers and typed structs for engine-owned control metadata (stream
delivery, retry attempt, control ids). See CQ-R3 and CQ-R4 in
[code quality](code-quality-and-rust-patterns.md).

### SI-06: Smaller error vocabulary per layer [V]

Split the 138-variant `CoreError` into subsystem errors that convert into one boundary error carrying
the stable code. Replace the 17 `String` payload variants with structured fields.

### SI-07: Runtime stages instead of god functions [V]

Turn `handle_run` (542 lines) and `handle_workflow_extension_activation` (811 lines) into a fixed
sequence of stage methods on a small context struct, with a handler per `JobKind`. The existing
RAII stage guards already name the stages.

### SI-08: Configuration in one place [V]

Group the 64 public fields of `HostOptions` into nested option structs behind a builder, read
environment variables only in binaries and composition roots, and generate the configuration
reference from the option types (part of it is already generated).

### SI-09: Less custom governance code [M] [J]

Repository tooling is 212 Python files and 49,911 lines, plus a 1,831-line architecture checker and
a 5,800-line Rust assembler. Much of it encodes unique invariants (contract digests, layering,
generated-file drift) and should stay. Some checks have standard replacements that need no
maintenance:

| Custom concern | Standard tool |
| --- | --- |
| Banned calls such as `env::var` in libraries, inline paths | Clippy `disallowed-methods` and `disallowed-types` configured per crate |
| Feature-matrix compilation | `cargo hack` |
| Unused dependencies | `cargo machete` or `cargo udeps` |
| Minimal dependency versions | `cargo +nightly update -Z direct-minimal-versions` in a CI job |
| Unsafe documentation | `clippy::undocumented_unsafe_blocks` |
| Large futures | `clippy::large_futures` |

Retiring a custom check in favor of a standard one reduces what a new contributor must learn.

### SI-10: Lighter documentation set [M] [J]

The repository holds about 2.9 MB of Markdown: 72 RFC files, 27 earlier analysis documents, 40
feature guides, guides, operations, and references. For one maintainer, keeping this consistent with
the code is a large recurring cost; several analyses already record drift between earlier statements
and the source. Suggested consolidation:

- Collapse closed RFCs into one-page decision records and keep the long form in git history.
- Generate every reference that can be generated (configuration, errors, CLI, metrics, operations).
- Keep feature guides user-task oriented; rename the Spanish file names (for example
  `03-values-types-and-serialization.md`) to English to match their content, with a redirect table.

## Extension

### EX-01: Embedded durable backend [J]

PostgreSQL is the only durable backend, and SQLite is explicitly not supported. An embedded backend
(SQLite, or an embedded key-value store such as `redb` or `fjall`) would unlock desktop
applications, CLIs, edge services, and simple single-node deployments, which are the natural users
of an embeddable engine.

The obstacle is the storage surface: `ExecutionStore` alone has 81 methods across eight role traits.
The enabling refactor is a **storage kernel**: a small set of primitives (append journal with
compare-and-set on revision, snapshot blobs, leases with fencing tokens, an outbox queue, a timer
index) and a generic adapter that implements the full port family on top of it. The PostgreSQL
adapter can keep its optimized implementation, and the conformance kit already exists to prove a new
backend.

### EX-02: In-process transport for embedded Hosts [J]

Serve the same service implementation over an in-memory channel when the SDK and Host share a
process, and keep loopback gRPC or Connect for `process` mode and remote Hosts. This removes the
socket requirement, per-call serialization, and the authentication handshake for the embedded case
without creating a second semantic path.

### EX-03: Typed operator authoring [V] [J]

Today an operator author writes a JSON Schema as `Map<String, Value>` and reads inputs from
`invocation.input.get("value")`. A generic adapter, without a procedural macro, would cover most
cases:

```rust
use std::future::Future;

use flektor_sdk::plugins::api::{Invocation, OperatorError};
use schemars::JsonSchema;
use serde::Serialize;
use serde::de::DeserializeOwned;

pub trait TypedOperator: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Serialize + JsonSchema;

    fn call(
        &self,
        input: Self::Input,
        invocation: &Invocation,
    ) -> impl Future<Output = Result<Self::Output, OperatorError>> + Send;
}
```

A blanket wrapper would implement `OperatorHandler` and derive `config_schema` and `output_schema`
from the types behind an optional `schemars` feature. This keeps the neutral JSON contract while
removing hand-written schemas and stringly input access. The project removed its `#[workflow]`
macro crate earlier; this proposal needs no macro.

### EX-04: Remote clients in more languages [D]

Python, Go, and JVM users have no client today ([SDK developer experience](../sdk-developer-experience.md)).
Because the Host speaks Connect JSON with versioned protobuf contracts, remote-only clients can be
generated without a native bridge. Start with one language and only the session, workflows, and
executions families.

### EX-05: Wasm components as the portable sandbox [D] [J]

Production sandboxing is Linux-only (cgroups v2 and Landlock), and the Wasm component runner and WIT
are unsupported in 1.0. Wasm components would give operator isolation on macOS and Windows and let
operators be written in any language that targets components. Wasmtime is already an optional
dependency of the plugin host (`wasm` feature) and of the Python provider [V]. This is a larger
project and belongs in the incubating ring until the core is published.

### EX-06: An execution and human-task console [D]

No user interface exists for executions or human tasks ([competitive gaps](../competitive-capability-gaps.md)).
A read-only console over the existing control API (list, timeline, trace, retry, signal) is the most
visible adoption feature for teams comparing workflow engines.

### EX-07: Testing extensions [D] [J]

- Turn the PERF-10 large-workflow generator into a property-based differential test of planner
  strategies.
- Offer replay of exported production histories as a regression test in the SDK testing module
  (`check_replay` exists; a documented workflow around it does not).

## What not to do

- Do not add more connectors or SDK languages with native bridges before the core is published and
  used; each one multiplies release, platform, and evidence work.
- Do not chase complete line coverage as a goal; keep coverage gates as a floor and spend the effort
  on property, mutation, and real-service evidence instead.
- Do not replace JSON at the user boundary; type the engine-owned data instead.
- Do not remove the conformance kits or the contract fixtures while simplifying; they are what makes
  the simplifications safe.
