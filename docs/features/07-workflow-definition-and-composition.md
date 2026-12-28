<a id="definición-y-composición-de-workflows"></a>
# Workflows, activities, control flow, and state

This reference covers workflow definitions, [activities](#actividades-y-unidades-de-trabajo),
[control flow](#control-de-flujo), and [execution state](#estado-contexto-y-datos-durante-la-ejecución).

<a id="resumen"></a>
## Summary

`WorkflowDocument` is the Graph authoring definition: `api_version`, `Workflow`, nodes, and
control-flow `edges`, with optional event catalog, tools, constants, defers, hooks, and templates.
`Workflow` owns the ID, entry, completion, schemas, sensitive data, output/store policy, profile,
placement, queue, decision budget, execution timeout, and invocation triggers. A Graph `WorkflowRegistration` adds scope,
version, and the validated document as its artifact.

The Rust domain's YAML parser is behind the `yaml` feature; JSON parsing stays available without it.
The default Rust SDK `authoring` profile enables YAML, while a build without it reports an
`invalid_document` diagnostic for YAML input. The parser and parity tests are in
`engine/host-api/src/domain/workflow/document/model.rs` (owned by `flektor-contracts`) and
`sdk/rust/src/authoring/`; the Host adapter maps the unavailable feature to a typed `CoreError` in
`hosting/src/host/product/source.rs`.

The document represents only a graph. It contains no Code expansion, functions, manifests, VM,
or `core.code` operations; those contracts live in the optional extension described in
[31](31-code-extension.md). Graph workflows can still be authored and executed with the Rust
`code` feature disabled.

<a id="cómo-se-valida-y-compila"></a>
## Validation and compilation

Conversion and validation live in `flektor-core::application::validate` and `semantic`; they validate
shape, graphs, expressions, schemas, budgets, events, `edges`/pull view, outcomes, and collaboration.
`WorkflowCompiler` caches `CompiledWorkflow`; `Planner` converts the compilation and snapshot into
ready nodes. Limits belong to the domain: document size, node/edge count, defer fan-out, and
combinator depth. In-process and ControlService Graph registration validate and compile the
definition before storing it. Registration rejects missing entries, undeclared edge endpoints,
unreachable nodes, cycles, invalid retry/timeout bounds, invalid weighted edges, and excessive
`ForEach` concurrency with stable diagnostics. Endpoint errors identify the source or target,
including nested `all` and `any` groups. A connector descriptor that omits an `inputs` graph rule
accepts incoming trigger edges; an explicitly declared zero-input rule continues to reject them.

Offline authoring exposes three explicit validation levels. Rust `Workflow::validate()` and the
CLI default to `structural`; `validate_catalog()` checks the embedded operation catalog, and
`validate_semantic()` also compiles expressions and checks reference prefixes, node existence and
ordering, reference scope, input schemas, and optional binding/secret names from an
`AuthoringProfile`. Raw JSON or YAML can use `Workflow::validate_semantic_bytes()` so semantic
diagnostics are still returned for references that structural parsing would reject. Reports carry
`levels_run`; `preflight` reports only `structural`. Semantic diagnostics include bounded,
deterministic suggestions and stable documentation topics, and do not include operand values.

The TypeScript `Workflow.validate` accepts a validation `level` and `allow` warning codes in its
options and routes semantic validation through the same Rust Wasm utility. The CLI accepts
`workflow validate <file> --level structural|catalog|semantic`; repeat `--allow <code>` to suppress
selected semantic warnings. `--remote` delegates to the Host and labels the result with
`levelsRun: ["host"]`. Offline results help authors catch mistakes earlier, while the Host remains
the final semantic authority.

### Node result cache policy

`nodes[].policies.cache` reuses a successful node output across executions. Its deterministic `key`
expression is hashed as canonical JSON. The default `node` scope includes the node fingerprint;
`shared` scope requires a namespace and allows compatible nodes to share entries within the same
product and organization. `condition` gates lookup and storage, while `lookupWhen` can disable only
lookup. `storeWhen` and `expiresAt` may read the current node's output. A zero or omitted
`ttlSeconds` stores no entry; `expiresAt` and `ttlSeconds` cannot be combined.

```json
{
  "policies": {
    "cache": {
      "scope": "shared",
      "namespace": "decision-reuse",
      "condition": "@context.reuse.enabled",
      "key": {
        "$pick": {
          "from": "@event.payload",
          "keys": ["documentNumber", "productId"]
        }
      },
      "storeWhen": {"$eq": ["@node.evaluate.output.statusCode", 200]},
      "expiresAt": "@node.evaluate.output.body.validUntil",
      "maxTtlSeconds": 2592000
    }
  }
}
```

Later nodes can read `@node.evaluate.cache.hit`, `storedAtMs`, and `originExecutionId`. A cache hit
skips the operation and is journaled as a normal successful attempt with `source: "cache"`; replay
uses that journaled result and never queries the cache. Outputs from secret-scoped attempts are not
stored. Cache failures bypass by default; `onError: "fail"` makes them fail the node. Per-process
`singleFlight` is optional. Prefer pure or idempotent operations because a hit suppresses execution.
Managed stateless Hosts use a volatile provider by default; Redis-backed Hosts can share entries
across processes. Set `HostOptions.nodeCachePolicy` to `"off"` for the compatibility rollback
window. The Rust SDK `runtime` profile enables `node-cache-compression`, which stores envelopes larger
than 4 KiB with zstd. The lighter `authoring` profile stores raw envelopes and uses a separate cache
key encoding segment, so entries are not read across profiles with different encodings. The policy
schema and local bounds live in `contracts/1.0.0/schemas/authoring.schema.json`
and `engine/host-api/src/domain/node/policies/cache.rs`; semantic checks live in
`engine/core/src/application/validate/definition/validator.rs`.

### Experimental TypeScript authoring tools

The experimental [`@flektor-io/authoring` package](../../sdk/typescript/packages/authoring/README.md)
provides in-process operation discovery, pattern examples, V1–V4 validation, sanitized explanation
and diff results, fixture simulation, and a model-adapter evaluation harness. Applications may expose
these functions through their own protocol. The package adds no listener, control operation, or
workflow registration path; an application reviews a document before registering it. The shared
[versioned operation catalog](../../contracts/1.0.0/operation-catalog.json) is generated from 22 core
and 24 connector descriptors and feeds both the TypeScript authoring package and Rust
`OperationCatalog`. It contains schema-valid input examples for every operation and twelve workflow
patterns. The package's `buildAuthoringSchema` builds a deterministic operation-specific schema for
the full catalog or a selected subset; its optional decoder-compatible profile inlines local
references with a bounded schema depth. Provider support for these schema features has not been
evaluated.
Simulation uses the SDK's native test session. The universal SDK package embeds the archive for
each supported target, so the first local simulation can start offline without a pre-populated
runtime cache.
For repeatable application-owned model evaluation, `baseline:ollama` runs the package's 100-task
corpus against locally installed `qwen3:8b` and `qwen3:30b` tags through localhost only; it never
downloads a model or calls a remote provider. Its report contains full prompts and responses and
should stay outside source control. Model calls and pass rates are outside CI.

### Host-free kernel execution

The repository contains an opt-in host-free interpreter owned by `flektor-core`, exposed in Rust
through `flektor_sdk::kernel` with the `kernel` feature. There is no separate Rust `flektor-kernel`
package. The versioned
`kernel.v1` profile accepts pure `MAPPING`, `MATCH`, `SET`, `ASSERT`, and `END` nodes, declared
synchronous application functions through `$call`, plus application-catalogued external operations.
Pure nodes and functions run in the kernel; external operations are returned as pending calls for the
application to perform and complete. The caller supplies execution identity, logical time, function
implementations, and operation results. Wasm function callbacks must return JSON synchronously;
Promise results fail with a stable diagnostic.

The kernel has no Host, persistence, secret store, or connector I/O. It rejects workflow retry and
timeout policies and does not imply durable side-effect handling. Its profile and schema are
`contracts/1.0.0/profiles/kernel.v1.json` and
`contracts/1.0.0/schemas/kernel-profile.schema.json`. The Rust package, Playground scenario, and
TypeScript kernel source support declared `$call` functions. TypeScript authoring simulation uses the
kernel for compatible workflows and reports the selected engine; workflows requiring external
operations or unsupported Host lifecycle features fall back to `TestSession`. The 73-case shared
corpus passes in the Rust kernel and SDK `TestSession`. Publication still requires the generated Wasm
artifact and cross-platform conformance evidence.

### Folding transformations and conditions

Semantic authoring validation reports advisory compaction warnings for pure transformations and
conditions that can be moved to a consumer or edge. It never rewrites the document, rejects a
workflow, or changes registration or execution. For example, a pass-through mapping can be folded
into the node that consumes its output:

```json
{
  "nodes": [
    {"id": "normalize", "operation": "core.mapping", "input": {"name": "@event.customer.name"}},
    {"id": "store", "operation": "core.mapping", "input": {"customer": "@node.normalize.output.name"}}
  ],
  "edges": [{"from": "normalize", "to": "store"}]
}
```

The consumer can own the same expression directly:

```json
{
  "nodes": [
    {"id": "store", "operation": "core.mapping", "input": {"customer": "@event.customer.name"}}
  ]
}
```

The validator reports `foldable_mapping_node` when a mapping output feeds one node input, no edge
predicate, `END` input, hook, or workflow output observes it, and its graph connections are plain
success edges. It excludes nodes with retry, timeout, cache, circuit breaker, repeat, cancellation,
output schema, placement, policies, or explicit trace capture. A node whose output is used only in
edge `when` predicates receives `condition_only_node` when it has one plain-success predecessor and
all outgoing edges are direct success routes whose predicates use its output. Entry conditions,
joined predecessors, and routes that would need more than a direct bypass are exempt. Two or more
consecutive foldable mappings receive one `foldable_mapping_chain` warning. Suggestions name the
consumer and input keys or the edge predicates to update. `compaction` summarizes the foldable node
count, chain count, and estimated node count after folding, and is present only while a compaction
warning remains.

Folding removes the node's activation, commit, and trace entry. A node with a per-node trace capture
policy is therefore never suggested. Authors may suppress a warning code using `allow` in Rust or
TypeScript semantic validation options, or repeat
`flektorctl workflow validate <file> --level semantic --allow <code>`. These lints run only at
semantic validation level.

<a id="workflow-authoring-guardrails"></a>
### Workflow-declared authoring guardrails

Guardrails are opt-in values in the workflow definition. `workflow.guardrails.ruleSet` selects the
immutable `decision-strict/v1` rule set. It assigns advisory, warning, or error severity to semantic
diagnostics; an error makes semantic validation and registration fail. Bare `allow` codes apply only
to advisory diagnostics. A non-advisory suppression must name its code and target and include a
reason, so it remains visible in definition diffs. No application-wide setting silently enables a
guardrail for an existing workflow.

`workflow.nullComparisonMode: "strict"` rejects null or missing operands in `$eq`, `$neq`, `$in`,
truthiness, and `$xor` with the stable `strict_null_operand` error. `$has`, `$isNull`, `$coalesce`, and
`$default` remain available for explicit null handling. The setting is serialized in the definition
and therefore follows the registered version during replay; omitting it preserves existing behavior.

`workflow.decisionContract` identifies the decision output path and favorable values. When present
with a rule set, semantic validation checks favorable routes for nullable equality and unconditional
edges, checks that external-effect failures cannot reach a favorable terminal, and flags decision
table or match nodes without a non-favorable default. These are correctness and review controls, not
a security boundary. The decision-table check is conservative: workflow registration sees only the
asset ID, version, and digest, so it cannot inspect the pinned payload. An author who has verified a
default in the asset can record a targeted suppression with a reason.

The `decision-strict/v1` warnings also flag SQL statements derived from expressions, literal HTTP
credentials, dynamic HTTP/GraphQL/S3 destinations, external operations inside uncontrolled loops,
and calls explicitly marked `costlySubjectCall` without a result cache keyed by the subject. The
annotation is on the node, outside connector input, and has no effect on execution. Bounded loop
concurrency, batching, or a cache prevents the loop warning. Cache recommendations do not enable a
cache automatically.

The profile annotation `x-flektor-classification` marks a schema field with a lowercase label of up
to 64 characters (`a-z`, digits, `.`, `_`, and `-`). Operation output schemas, node `outputSchema`,
workflow `inputSchema`, and `workflow.sensitiveData` contribute classified paths. The static analyzer
follows `@` references through mappings and expressions. It blocks classified values in cache keys,
failure messages, and workflow or node trace capture-all; HTTP requests, published events, and
workflow responses produce warnings. These diagnostics run only when the workflow selects
`decision-strict/v1`. They are authoring review controls, not runtime data-loss prevention, and
per-destination allowances remain an embedding-application responsibility.

Rust, TypeScript, and `flektorctl workflow validate <file> --level semantic` use the same Rust
diagnostics. Suppression reasons and diagnostic locations are covered by the shared contract
fixtures. The offline command `flektorctl workflow validate-decision-table-asset <asset.json>` checks
one decision-table payload without starting a Host. The Rust `flektor-decision-table` connector API,
CLI, and experimental TypeScript authoring utility use the same bounded analyzer through private
Wasm bindings. Since the current
Host has no asset-registration validation hook, applications should run the offline analysis before
registering the pinned asset. It reports gaps and overlaps by rule IDs and partition indexes, never
by production input values. A region or comparison budget limit produces
`decision_table_coverage_truncated` rather than an incomplete coverage claim. These checks do not
change decision-table evaluation.

### Deterministic expression numbers

`$math` uses an allowlist of deterministic functions (`abs`, `min`, `max`, `floor`, `ceil`,
`round`, `int`, and `sign`), accepts formulas up to 4,096 bytes and at most 128 variables, and
rejects integer inputs or results outside the ECMAScript safe-integer range. Integral results are
stored as JSON integers; other results use finite binary64 values. Shared canonical JSON applies
the same numeric profile at cross-language boundaries. Predicate comparisons and `$min`/`$max`
compare parsed JSON integer and decimal values without converting their ordering to `f64`, so
distinct integers retain their order inside Rust expression evaluation. The implementation and
boundary tests are in `engine/core/src/expressions/{math,numeric,lite,value,operators,aggregate}.rs`.

<a id="perfil-de-json-schema-de-flektor"></a>
### Flektor JSON Schema profile

Workflow schemas and `FLEKTOR.DATA:VALIDATE` share the canonical JSON Schema profile exported by
`flektor-plugin-sdk`, whose implementation lives in `plugins/api/src/api/json_schema`. Consumers
depend on that owner directly; there is no intermediary `flektor-json-schema` crate. Host API
exposes the profile to domain workflow validation. The domain adapter preserves the existing
`domain::workflow::{SchemaValidator, SchemaLimits, SchemaMode, SchemaViolation}` paths and
translates neutral `SchemaIssue` diagnostics into `ValidationIssue`.

Flektor JSON Schema Profile v2 is based on Draft 2020-12 but does not claim full dialect support. It
accepts `$schema`, `$defs`, local `$ref`, `type`, `properties`, `patternProperties`, `propertyNames`,
`required`, `dependentRequired`, `additionalProperties`, `items`, `prefixItems`, `contains`,
`minContains`, `maxContains`, `minItems`, `maxItems`, `uniqueItems`, `enum`, `const`, `not`,
`minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `minLength`, `maxLength`,
`pattern`, `format` (`date-time`, `uri`, `date`, `uuid`, `email`, `ipv4`, and `ipv6`),
`contentEncoding`, `minProperties`, `maxProperties`,
`if`, `then`, `else`, `oneOf`, `anyOf`, `allOf`, and `default`. Unsupported keywords and formats
fail compilation with stable codes; `contentEncoding` is metadata and does not decode or validate
instance strings. The `email` format accepts an ASCII dot-atom local part and LDH hostname labels;
it rejects quoted local parts, comments, IP-literal domains, and addresses over 254 bytes or local
parts over 64 bytes. `$ref` is restricted to local pointers under `#/$defs/`; recursive references
are bounded by the reference-depth limit. A Host `schemaRef` is separate from JSON Schema reference
evaluation.

Default limits are 1 MiB per schema, 64 schema levels, 16 reference levels, 256 properties, 128 enum
values, 512 bytes per pattern, 4 MiB per instance, 1,000,000 validation steps, and 32 retained
diagnostics. For `uniqueItems`, each array element consumes one validation step and exact equality
checks consume an additional step only for values in the same hash bucket; hashes only narrow the
candidates and never determine equality. Patterns use the bounded `regex-lite` engine, whose syntax is smaller than the full
Unicode-aware Rust `regex` syntax; Unicode property escapes such as `\p{Letter}` are rejected with
the stable `invalid_schema` diagnostic. The profile is public through the Plugin SDK;
workflow-specific adapters remain in the domain. Canonical sources and tests are in
`plugins/api/src/api/json_schema/` and
`engine/host-api/src/domain/workflow/schema/`; the vendored official Draft 2020-12 subset and Flektor profile
v2 cases are under `plugins/api/tests/suite/`.

When accumulating edges that converge on one destination, `desugar` adds each term to the existing
`Any` formula without copying the prefix again. For fan-in to a single destination, this phase costs
O(E + S), where E is the number of edges and S is the size of the materialized formula. Full
validation also checks nodes and references; the `fan_in_validate` lane reports that end-to-end
time without attributing it only to `desugar`. The many-edge fixture preserves authoring order and
a flat OR formula in `many_edges_to_one_target_preserve_authored_order_without_nested_or`.

## Internal example: minimum document model

`WorkflowDocument` is the private domain representation; consumers use the published `Document`
API from `flektor-sdk`. The domain model is owned by
`engine/host-api/src/domain/workflow/document/model.rs`.

```text
WorkflowDocument::from_json_str(authoring_json)
doc.workflow.id
```

The public parser is documented in the [Rust SDK guide](../../sdk/rust/src/README.md#minimal-usage).

<a id="authoring-offline-con-flektorctl"></a>
## Offline authoring with flektorctl

`flektorctl workflow digest` computes the document digest with `flektor-sdk`. `workflow explain`
shows a structural view as a name, JSON, or Mermaid; Mermaid IDs are sanitized deterministically
and edges preserve dependency relationships. `workflow diff` compares two documents converted to
the domain model and preserves their change and compatibility categories without inventing risk
levels. These operations are local and do not require a remote endpoint.

`flektorctl workflow diff` and `compare_definitions` in the Rust authoring SDK expose the same
versioned semantic result. `compareDefinitions` in `@flektor-io/authoring` delegates to the Rust Wasm
implementation. The result reports `compatible`, `risky`, or `breaking` changes and a suggested
version bump; these classifications describe definition compatibility and do not move a registration
or change the version pinned by a running execution. Values are redacted by default, including values
inside edge conditions. The CLI's `--include-values` flag opts into values for trusted local review;
Rust and TypeScript callers can set `include_values`/`includeValues` and
`sensitive_paths`/`sensitivePaths` to include non-sensitive values while keeping selected paths
redacted. Inputs are limited to 1 MiB each, and the detailed
change list defaults to 500 entries with an upper bound of 10,000 and a `truncated` marker.

The TypeScript `structuralDiff` remains available for a value-free JSON structure view. It does not
report semantic compatibility classes or version-bump suggestions; use `compareDefinitions` when
reviewing workflow behavior and compatibility.

Sources: `apps/cli/src/commands/workflow.rs` and `apps/cli/src/operations/mod.rs`. Golden coverage and
format-stability tests are in `apps/cli/tests/operations.rs` and
`apps/cli/tests/fixtures/workflow-{digest,explain}.json`.

The experimental TypeScript package `@flektor-io/authoring` can build a versioned, names-only
`AuthoringProfile` from Host options. It copies profile, resource, and subscription keys, accepts
secret aliases and the exact operation allowlist from the application, and exposes egress origins only
by explicit opt-in. `allowedProfileAreas` scopes both `getHostProfile` and profile-dependent semantic
checks for each authoring session. Rust applications can build the same value from `HostOptions` or by
hand. Flektor adds no endpoint or control operation for this profile; the application owns any sharing
transport. See the [authoring SDK guide](../../sdk/typescript/packages/authoring/README.md#host-authoring-profile)
and the [versioned schema](../../contracts/1.0.0/schemas/authoring-profile.schema.json).

<a id="versionado-composición-y-restricciones"></a>
## Versioning, composition, and constraints

`DefinitionArtifact` controls canonical bytes, provenance, signatures, and trust policy;
`ExecutionBinding` allows a version or tag. `WORKFLOW_CALL` requires `workflowId` and accepts one of
`version` or `versionTag`. Its bindings can map `input.map`, apply `bindVariables`, and reshape the
child's flat output with `output.map`; without a map, the result remains at
`@node.<call>.output.*` (with no nested `output` field). The `version` may be an expression. A
literal `$weightedPick` candidate list is checked against registered target versions when the Host
registers the caller; an unknown candidate produces `WORKFLOW_CALL_VERSION_UNKNOWN`. The resolved
version is returned in the call node output.

`$weightedPick` chooses among at most 64 `[value, weight]` pairs using the canonical key and salt
with `$hashBucket`. Weights are non-negative integers whose sum is between 1 and 1,000,000. The
result is stable for a key while the choices and salt stay fixed. A router can use that result as
its child version:

```json
{
  "id": "route",
  "operation": "workflow_call",
  "input": {
    "workflowId": "credit-decision",
    "version": {
      "$weightedPick": {
        "value": "@event.context.routingKey",
        "salt": "policy-7",
        "choices": [["12", 80], ["13", 20]]
      }
    },
    "input": {"map": {"context": "@event.context", "payload": "@event.payload"}}
  }
}
```

The selected version's result answers the call; Flektor does not compare candidate outputs. Create a
new router version when changing weights or salt so a deployment's routing policy remains pinned.
For a shadow sample, gate a second `WORKFLOW_CALL` with `$hashBucket` and set both `async` and
`detached` to `true`. Detached calls are best-effort and never delay or fail the caller. If the Host
cannot admit one, the output has `started: false` and a bounded reason (`HOST_SATURATED`,
`VERSION_NOT_FOUND`, or `CHILD_START_FAILED`); successful starts return the existing execution and
version metadata. Child failure does not change the caller's result.

Synchronous children running in the same in-process Host notify a suspended caller when they reach
a terminal state. Other stores and remote children retain polling, controlled by the Host option
`workflowCallPollIntervalMs` (default 250 ms; range 1–60,000 ms).
Authoring `apiVersion` and Graph `api_version` accept the 1.0.x patch series; other major/minor
versions are rejected.
Terminal defers record a receipt before starting the child, subject to depth/fan-out limits.
Changing a registered definition does not retarget an existing execution: its registration and
execution pins remain fixed. Use the durable migration plan and apply flow to move a live execution to
an exact registered version; the plan reports target-pin blockers before any state changes. See the
[engine upgrade runbook](../operations/engine-upgrades.md).

The built-in Host limits `WORKFLOW_CALL` nesting to 64 child edges. Root and legacy execution
contexts default to depth 0; each started child persists its incremented `workflowCallDepth` and
immediate `parentExecution`. A call that would start depth 65 fails before child creation with the
terminal `WORKFLOW_CALL_DEPTH_EXCEEDED` error. Cancelling a parent synchronously cancels its active
`WORKFLOW_CALL` descendants, including Code calls; defers are not part of that cascade. PostgreSQL
stores and indexes parent links, and its child-start transaction locks the parent: a concurrent
child either commits before cancellation and is found by the cascade, or sees the cancellation and
is rejected. The cancellation transaction also records a `WorkflowCallCancellation` job in the
execution outbox. A worker can resume the bounded, idempotent cascade after a process stops between
the parent transition and descendant completion; the job is acknowledged only after the cascade
succeeds. This job bypasses workflow node placement and pinned-plugin checks because it performs
core lifecycle work. PostgreSQL persists the job through its transactional internal job outbox.
Before running a pending child job, the worker checks persisted parent state and cancels the child
if the parent is already cancelled. This covers an older child-start job delivered before the
recovery job after restart. The real PostgreSQL Engine test injects a failure on the second child,
verifies that the parent and first child are cancelled, restarts Runtime, and confirms that the
remaining child is cancelled before its node runs. Separate PostgreSQL tests cover outbox lease
recovery after pool reopen and rejection of a child admitted after parent cancellation.
Other stores must preserve queued jobs across restart for the same recovery behavior. Workflow-call
idempotency does not promise exactly-once execution of external effects.

`lets` rewrites authoring aliases before planning: each entry is a single-key map, forward
references are not supported, and secrets are not materialized. `includes` imports `consts`,
`sensitiveData`, or `retryProfiles` from another document by `ref`. `fragments` expands
`core.fragment` nodes together with fragment edges, then removes the `fragments` map; expansion
emits `edges`, not control-flow node fields. Sources:
`engine/core/src/application/semantic/{authoring,from_authoring}.rs` and
`contracts/1.0.0/schemas/authoring.schema.json`.

<a id="código-fuente-y-tests-relacionados"></a>
## Related source code and tests

- `engine/host-api/src/domain/workflow/{document/mod,definition,registration,program,graph/mod}.rs`.
- `engine/core/src/application/{validate/mod,semantic/mod,plan/compiler,plan/planner}.rs`.
- `engine/core/src/application/plan/fixtures.rs` and `contracts/1.0.0/fixtures/authoring-structural.json`.
- The Code module is documented separately in [31](31-code-extension.md).

<a id="paridad-de-authoring-graph"></a>
## Graph authoring parity

The public Rust authoring surface is in `sdk/rust/src/authoring/workflow.rs`; remote SDKs preserve
`WorkflowDocument` as JSON/YAML and each provides its own builder. JSON and YAML convert to the
same Graph model. The authoring SHA-256 digest uses the `flektor.authoring.v1\0` domain, sorts
object keys recursively, and preserves array order and authored operation spelling. Thus
`core.mapping` and `mapping` can compile to the same operation while producing distinct source
digests. The Rust parser is authoritative for digests and diagnostics; SDKs perform local preflight
while the Host retains semantic validation authority.

The public TypeScript SDK routes synchronous structural preflight, operation JSON Schema checks,
offline semantic diagnostics, strict YAML parse/emit, and SHA-256 to private Rust Wasm utilities. Node registers these utilities
from the SDK entrypoints and loads the Wasm module on first use. The owner paths are
`engine/core/src/kernel/wasm_binding.rs`, `sdk/typescript/packages/types/src/engine.ts`, and
`sdk/typescript/packages/core/src/`; focused Rust utility tests and the TypeScript Core suite live
beside those owners. The Wasm target build and final package-size measurement remain unverified
because the existing Host egress module uses `reqwest` APIs unavailable on `wasm32-unknown-unknown`..

<a id="actividades-y-unidades-de-trabajo"></a>
## Activities and work units

### Summary

An activity is a `NodeDefinition` with an `Operation`, resolved JSON input, policies, and an
output, pause, or error. Built-ins are coordinated by `BuiltinOperators`; provider operators are
registered through the plugin contract. The abstraction is internal except for the plugin handler.

The TypeScript managed Host may register trusted application handlers with `defineHostOperator` and
`hostOperators`. They use the `APP.<area>:<operation>` namespace, carry schemas, an effect class,
timeouts and payload/concurrency bounds, and execute through the authenticated PortBridge. This
path is process-local and is not a sandboxed plugin. The embedding application owns its I/O and
credentials; see [plugins](17-plugins.md#public-contract) for the trust boundary and diagnostics.

<a id="operaciones-verificadas"></a>
### Verified operations

| Operation | Behavior |
| --- | --- |
| `MAPPING` | Returns the resolved input values without mutating them. |
| `SET` | Applies `VariablePatch { set, unset }`. |
| `DELAY` | Waits for a non-negative `durationMs` or RFC3339 `until` within the Host `maxTimerMs` limit; the fields are mutually exclusive. It suspends when a scheduler is available. |
| `END` | Completes with class `http`, `event`, `data`, or `none`. |
| `WAIT_EVENT` | Suspends until an event/correlation key and optional predicate match. |
| `ASSERT` | Evaluates a deterministic expression and fails only with configured `FLEKTOR.ASSERT.*` codes. |
| `MATCH` | Selects the first ordered case and preserves its identity in the journal. |
| `BATCH` | Plans deterministic chunks with bounded concurrency; nested `BATCH` is rejected. |
| `PATCH` | Applies RFC 6902 or RFC 7396 atomically and within configured bounds. |
| `WAIT_CALLBACK` | Uses the durable awakeable/promise path with a `timeoutMs` within the Host `maxTimerMs` limit. |
| `PUBLISH_EVENT` | Persists a publication intent in the existing outbox. |
| `WORKFLOW_CALL` | Resolves a workflow, version, or tag and may run asynchronously. `version` accepts an expression, including `$weightedPick`; `detached: true` requires `async: true` and starts best-effort. The child's terminal payload is flattened into `@node.<call>.output.*` alongside reserved metadata (`workflowId`, `executionId`, `runId`, `version`, `workflowStatus`, `variables`, `receiptOutcome`, `started`, and optional `reason`); this metadata wins on collisions. |
| `STATE` | Reads and writes key-value state. A write is stored with the transition that completes the node. Each key has a revision that counts its writes and starts again after a delete. `expectedRevision` and `createOnly` fail the node with `STATE_CONFLICT` when the key does not match. If another branch changed the key first, the node runs again. |
| `Custom` | Runs an injected handler from the catalog. |

`ControlNode::ALL` also lists `LOCK`, `SIGNAL`, `PROMISE`, `FOR_EACH`, `TRY`,
`CONTINUE_AS_NEW`, and `HUMAN_TASK`; see [control flow](#control-de-flujo). Each node accepts
input, preconditions, timeout/retry/repeat/cache/circuit breaker, `cancel_on`, output schema,
placement, and `hermetic` posture. Graph control flow is declared in document-level `edges`, not in
the node; `nodes[].triggers` is rejected with `triggers_removed`.

### Internal example: MAPPING activity

The built-in operator composition is private to the application layer. Its implementation is
owned by `engine/core/src/application/operators/executors/mapping.rs`.

```text
Mapping::new(Some({ "answer": 42 }))
operator.validate()
```

Executing it requires an internal `NodeContext`, `ResolvedInput`, and `NodeRuntime`; consumers use
the public authoring document instead.

<a id="entradas-salidas-y-fallos"></a>
### Inputs, outputs, and failures

The authored input is `Map<String, Value>`, which the planner converts to a snapshot-backed
`ResolvedInput`. `RunOutcome` represents completion or suspension. Executors convert configuration
failures into `CoreError` or node errors. Custom activities and connectors must check cancellation
and deadlines and return typed errors. They should not perform I/O while evaluating expressions or
retain secrets in durable output.

<a id="persistencia-y-replay"></a>
### Persistence and replay

The runtime persists transitions and results through `ExecutionStore`; an already committed output
is reused during replay. This does not make an external effect idempotent: the handler must use the
invocation key when the provider supports it. See [09](09-deterministic-replay-and-durable-execution.md) and
[idempotency](09-deterministic-replay-and-durable-execution.md#idempotencia-y-efectos-secundarios).

### Related source code and tests

- `engine/host-api/src/domain/node/{definition,operation,control_node}.rs`.
- `engine/core/src/application/operators/{registry,config}.rs`.
- `engine/core/src/application/operators/executors/*`: tests for each built-in.

<a id="control-de-flujo"></a>
## Control flow

### Summary

Public authoring builds the graph with `workflow.entry` and document-level `edges`. Each edge
declares `from`, `to`, and optionally `on` and `when`; the engine desugars that canonical form into
the internal `ReadinessFormula` view consumed by the planner, graph, and runtime. `nodes[].triggers`
is no longer part of the public wire format and is rejected with `triggers_removed`. The control
plan adds durable composition.

<a id="construcciones-soportadas"></a>
### Supported constructs

| Mechanism | Evidence and condition |
| --- | --- |
| Sequence, branch, and join | `edges`, `from.all`, `to.all`, `to.any`, and `on` states. |
| Failure paths | `failed` handles, error-filtered edges, `OnFailure`, `TryPlan`, and compensation. Filtered failure edges use `errorCodes`, `httpStatuses`, `transportKinds`, and `domainCodes`; the first matching edge in authoring order wins, followed by an optional default edge. |
| Iteration | `ForEachPlan`, where `as` is `item` and `maxConcurrency` is 1 unless the node says otherwise, with a concurrency limit of 256 and aggregation/error rules; `while` evaluates a condition between sequential body iterations and requires a limit from 1 to 10,000. |
| Locks and rate/concurrency control | `LockPlan`, `FlowControl`, `ConcurrencyControl`, throttle/rate/debounce/singleton. |
| Signals and promises | `SignalPlan`, `PromisePlan`, combinators, wakeups, and durable ports. |
| Subworkflow | `WORKFLOW_CALL` by ID/version/tag and `async`. |
| Suspension | `DELAY`, `WAIT_EVENT`, promises, human tasks, and extensions. |
| Selection | `MATCH` uses ordered persisted cases, the full expression context, and an optional default. |
| External wait | `WAIT_CALLBACK` uses a durable promise/awakeable and digested token, and returns what the callback sent as `payload`. `wait_event`, `wait_callback`, `human_task`, and promise waits accept `timeoutMs`; expiration completes the node with `timed_out`, so an edge can route the timeout. |
| Publication | `PUBLISH_EVENT` preserves the transition and publication intent in one logical write; the existing publisher handles leases, acknowledgements, and sweeping. |
| Batches | `BATCH` is a plan distinct from `FOR_EACH`, with ordered chunking and aggregation; nesting is rejected. |
| Continue as new | `ContinueAsNewPlan` and restart receipt. Long-lived loops and waits should start a fresh run before the 50,000-entry timeline cap, carrying only the declared state required by the next run. |
| Human approval | `HumanTaskPlan` and existing state/ports; no built-in UI is provided. |
| Weighted selection | `to.any` with leaf `weight`; the planner journals one arm and reuses it during replay. |

Completing, rejecting, or canceling a human task requests the durable wake for the invocation
waiting on that task. The wake payload preserves the redaction configured in the workflow. If no
active subscription matches the task, the control updates its state without enqueueing a wake.

Timer values are bounded by the Host `maxTimerMs` limit. Stateless Hosts default to 24 hours;
durable Hosts default to 365 days, and either limit can be lowered in Host configuration. The
authoring schema caps timer values at the durable maximum. `DELAY.durationMs`, `DELAY.until`, and
suspending-node `timeoutMs` values are checked against the selected Host limit.

The default 30-second node timeout does not shorten a `wait_event` `timeoutMs`. A node that declares
`policies.timeout` bounds the wait to the shorter of the two. A signal is addressed to its execution
and handler node: one that arrives before that node is waiting is held for the event buffer TTL, 30
seconds by default, and delivered when the wait registers.

`workflow.timeoutMs` starts one execution deadline at start. It uses the same Host limit and ends
the run through cancellation with the stable `EXECUTION_TIMEOUT` code. A start option may provide a
shorter `timeoutMs`, but it cannot extend or add a document timeout. `continue_as_new` carries the
original absolute deadline to the next run.

### Inline body scope

`while` body steps run one at a time. Each step can read the outer event, context, workflow
variables, and upstream node outputs, along with outputs and variable changes from earlier steps in
the body. `@item.index` is zero-based. Variable changes from one iteration are persisted before the
next condition is evaluated and are returned to the parent workflow when the `while` node completes.
The iteration progress and outputs are restored from durable state during replay.

`for_each` binds the current item as `@item` (or the configured `as` name); dotted references such
as `@item.customer.id` select fields inside that item. Iterations can run concurrently up to
`maxConcurrency`, so their body execution is isolated per item. A `for_each` body does not read
outer workflow variables or node outputs, and its variable patches do not escape the body. Use
`while` when sequential steps need shared workflow state.

A body step has an `id`, an `operation`, and an `input`. It can also set `timeout`, `retries`,
`circuitBreaker`, `hermetic`, `acknowledgeDuplicateEffects`, `placement`, and `dispatch`. Validation
checks every step of a body, at any depth, before the workflow is registered:

- `invalid_body_step` points to the field that is missing, unknown, or has the wrong type.
- `unsupported_body_step` names an operation that a body cannot run, such as a wait. Move that step
  to a node of the workflow.
- Guardrails and data-classification rules also apply to the steps inside a body.

### The result of a workflow

`core.end` sets the result. Without `core.end`, the result is the output of the last step that ran.

### Steps that never run

A node must be reachable from an entry node. Otherwise validation reports `unreachable_node`. These
nodes need no edge, because the engine starts them: compensation steps, the target of a signal
handler, and the target of `on_budget_exhausted: degrade`.

A reference works only as a complete value. `"Hello @event.name"` stays as text, and validation
reports the `reference_in_text` warning. Use an expression such as `$concat` to build the text.

### Graph document or Code

| Need | Use |
| --- | --- |
| A reviewable graph of steps, branches, joins, waits, and bounded iteration | Graph document |
| A small sequential body with a bounded condition | Graph `while` |
| A reusable body with more than a few steps | `workflow_call` to a separately versioned Graph workflow |
| A deterministic custom transformation or library integration | Custom operator called from Graph |
| General-purpose control flow or logic that changes at run time | Code workflow |
| A definition that can be digested, diffed, and migrated declaratively | Graph document |

Execution timelines are capped at 50,000 entries by default and warn once at 80%. Use a
`continue_as_new` node for a long-running loop or wait: pass the cursor or other required values in
the event and list durable values in `carryState`. The next run receives a fresh timeline; history
is never truncated. See the [resource policy](28-limitations-and-absent-capabilities.md#resource-and-backlog-policy).

A `$not` edge condition is explicitly rejected: the absence of an event does not produce a durable
transition. Negation must be placed inside the `when` predicate, which is preserved as
`ReadinessFormula::Event.match`. Cycles are detected in `ReadinessGraph`; terminal nodes cannot
emit new edges.

A `when` condition on a `from.all` join is evaluated after every source finishes. On a `from.any`
join it is evaluated as sources finish; if it cannot be evaluated yet, the target waits while
another source can still finish. When no source is left and the condition still cannot be evaluated,
for example because it reads a missing field or compares incompatible types, the target node fails
with `NODE_FAILED` without starting. Finished sources keep their results and do not run again. The
failure then follows the usual rules: `onFailure`, `failed` edges, and compensation. The source
evidence is `sdk/rust/tests/unevaluable_conditions.rs`.

### Internal example: branch and join

`Edge` and `Endpoint` belong to the private domain graph model in
`engine/host-api/src/domain/workflow/document/edges.rs`; they are not public document-building APIs.

```text
Edge {
    from: Endpoint::all([Endpoint::node("a"), Endpoint::node("b")]),
    to: Endpoint::node("join"),
}
```

`ReadinessFormula` remains an internal model in a private crate and only represents the derived
pull view; the graph/plan boundary builds the index once from `document.edges`. An exclusive
`to.any` with leaf `weight` values forms a weighted menu: the planner extracts the
`$flektorWeighted` marker, selects a destination with `DurableRng`, and persists
`edge.weighted_choice` in the timeline for replay. A menu is one deterministic choice site per
execution, so it selects the same destination each time that edge is reached in a loop; replay
reuses the journaled selection. Multiple edges to the same `to` are combined as
OR; AND is represented by `from.all` within a single edge.

Desugaring accumulates conditions from multiple edges to the same destination in authoring order,
moving the previous formula instead of copying it for each addition. The planner maintains an
entry-node marker and a cursor to extract the smallest ready node; a later insertion of a smaller
ID advances the cursor again. These are internal details of
`engine/host-api/src/domain/workflow/document/edges.rs` and `engine/core/src/application/plan/{compiler,types,readiness_formula}.rs`
and do not change the document or observable ordering. The tests
`many_edges_to_one_target_preserve_authored_order_without_nested_or` and
`ready_node_set_accepts_an_earlier_id_after_advancing_its_cursor` cover these invariants.

Full validation checks IDs, references, cycles, reachability, HTTP exhaustiveness, and descriptor
rules before planning.

Cycle detection uses an iterative depth-first traversal and selects the lexicographically first
cycle deterministically, so the reported `cycle_detected` path is stable across runs. The
implementation and its 8,192-node and multi-cycle tests live in
`engine/host-api/src/domain/workflow/graph/readiness.rs`.

<a id="limitaciones"></a>
### Limitations

An independent switch, arbitrary edge-based loops, and short-circuiting as a separate primitive
are not supported. `while` is bounded and sequential; it does not permit nested controls or
suspension inside its inline body. The supported set is defined by `ControlNode::ALL` and
`ControlPlan`; do not replace that list with capabilities from an out-of-scope API/SDK.

<a id="código-fuente-y-referencias"></a>
### Source code and references

- `engine/host-api/src/domain/workflow/document/edges.rs`.
- `engine/host-api/src/domain/node/{readiness,control_node,flow_control}.rs`.
- `engine/host-api/src/domain/workflow/graph/{readiness,connection}.rs`.
- `engine/core/src/application/plan/control_flow/{types,implementation}.rs`.
- `engine/core/src/application/plan/readiness_formula.rs`.
- `engine/core/src/application/plan/{compiler,types}.rs`.

<a id="estado-contexto-y-datos-durante-la-ejecución"></a>
## Execution state, context, and data

### Summary

Execution state is not one unstructured JSON value. The domain distinguishes snapshots, variables,
outputs, errors, status, pins, promises, sagas, incidents, human tasks, and pending gates. The
planner exposes an `ExecutionSnapshot` to each node's resolver without mutating persisted state
during evaluation.

<a id="modelo-conceptual"></a>
### Conceptual model

`ExecutionContext` contains execution identity, scope, time, and metadata; `NodeContext` adds
cancellation and node context. `Environment`/`Env` give expressions read access to events, context,
output/error/status, variables, config, and constants. `Output` can produce values, a
`VariablePatch`, and extension-state patches. `NodeStatus`, `WorkflowStatus`, and `AttemptStatus`
describe lifecycle; suspension causes include timers, events, promises, and control.

<a id="persistencia"></a>
### Persistence

`ExecutionStore` receives `TransitionCommit`/deltas and maintains executions, journal/events,
claims, queues, outbox, and replay paging. `StateStorePort` is a separate port for scoped state.
Runtime decides which transitions are valid; the Host supplies storage and guarantees the
operations its implementation advertises. Core does not select a specific SQL database.

The in-memory `VolatileStateStore` installed by `HostBuilder::in_memory` applies each state mutation
atomically within its scope. `Set`, `Patch`, and `Clear` enforce expected revisions; `Patch` uses the
domain patch rule, and `ClearAll` is restricted to the requested scope and namespace. A failed
operation leaves the mutation unpublished. The implementation and regression tests are in
`engine/runtime/src/local/volatile/state.rs`.

In the stateless Host, terminal cleanup releases the `Execution` scope of the finished execution and
the `RootExecution` scope only once the root has terminated and no running execution shares it
(`VolatileStateStore::remove_scope`, driven by `VolatileExecutionCleanup` in
`engine/runtime/src/local/volatile_cleanup.rs`). `Workflow`, `Namespace`, and `Entity` state is
shared by design and survives every execution; its lifetime belongs to the consumer. Evidence:
`stateless_cleanup_releases_execution_scoped_state_promises_and_timers`,
`stateless_cleanup_keeps_workflow_namespace_and_entity_state`, and
`stateless_cleanup_releases_root_execution_state_only_when_root_terminates` in
`sdk/rust/tests/protocol/embedded_host.rs`.

### Internal example: variable patch

This representation belongs to the private domain model and is not a public SDK construction API.
Its owner is `engine/host-api/src/domain/node/patch.rs`; the runtime applies patches through validated
execution transitions.

```text
VariablePatch {
    set: { "region": "ar" },
    unset: ["obsolete"],
}
```

The `SET` executor creates this structure, and the planner/runtime incorporates it durably;
creating it directly does not persist anything.

<a id="límites-y-rehidratación"></a>
### Limits and rehydration

Snapshots are subject to payload and retention limits. `ExecutionDelta` stores the current
`TransitionProjection`; rehydration and replay use persisted control, checkpoints, and the journal
rather than local memory. Some values are redacted before
export/persistence according to policy; secrets must not remain in the journal or snapshot.

### Source code and references

- `engine/host-api/src/domain/{context/mod,state/mod,node/input,workflow/status}.rs`.
- `engine/host-api/src/{durable_record,durable_types,ports/execution,ports/state}.rs`.
- `engine/core/src/application/plan/planner.rs`.
