# LLM workflow authoring review

Reviewed on 2026-11-18 against commit `224aafe4`. This is a scoped source review of how an LLM can
produce valid Flektor workflow documents from natural language without being given the repository's
source: what Flektor already offers for validation and introspection, what is missing, and a design that
is measurable. No LLM was called, no Host was run, and no benchmark was executed. Priorities are
reviewer estimates.

## Scope and method

- **Read:** `contracts/1.0.0/{operations.json,first-party-connector-catalog.json,capability-descriptors.json}`
  and the schemas under `contracts/1.0.0/schemas/`; `contracts/1.0.0/fixtures/validation-diagnostics.json`;
  `sdk/rust/src/authoring/{workflow,diagnostics}.rs`; `sdk/typescript/packages/core/src/{catalog,validate,
  explain,testkit}`; `engine/application/src/operators/dsl_schema.rs`; `engine/expressions/src/reference.rs`;
  [feature 07](../features/07-workflow-definition-and-composition.md); the connector guides; and the RFCs
  [EXPR-00](../RFC/RFC-EXPR-00-evaluator-correctness-and-architecture.md) and
  [DUR-01](../RFC/RFC-DUR-01-connector-effect-safety.md).
- **Executed:** the throwaway programs listed in [Executed evidence](#executed-evidence), run from a scratch
  directory. Nothing in the repository was modified.
- **Not done:** the repository's own `flektorctl` could not be built (see the evidence), so Host-level
  validation was not exercised. Provider-specific limits of structured output were not checked.

## Summary

1. **The document is a good target for generation.** It is declarative JSON or YAML with a published
   schema and a stable diagnostic vocabulary, so a model never needs the engine source.
2. **"Valid" has six levels, and the cheap validators only reach the second.** Parsing, structure,
   operation and input shape, Host compilation, behavior, and authorization are different questions.
   The Rust `validate()` and the TypeScript `preflight` are structural by design; the Host keeps semantic
   authority.
3. **Today's tooling accepts documents the Host would reject.** An invented reference (`@input.x`) and an
   SQL node with the wrong input shape both pass `preflight` with `valid: true`. The engine rejects the
   reference at expression compile, with an error text of `<redacted>`.
4. **The authoring schema cannot constrain what matters.** `operation` is a free string and `input` is
   `{}`, so a schema-constrained decoder fixes the skeleton but not the operation names or their inputs.
5. **There is no machine-readable input schema for most connector operations.** The core catalog has 7
   operations, and request schemas exist only for HTTP, GraphQL, messaging, S3, cache, and audit. SQL,
   data validation, decision table, shell, and the others have none in `contracts/`.
6. **The right design is tool-based, not prompt-based.** Give the model small tools (describe an
   operation, list this Host's bindings, validate at a level, explain, simulate), generate every answer
   from the source of truth, return structured diagnostics with valid alternatives, and require human
   approval before registration.
7. **The work is mostly generation and plumbing, and it adds no endpoint.** Four gaps need Flektor changes
   (a complete generated operation catalog, a per-operation authoring schema, offline semantic validation
   that checks references, and an authoring profile that the embedding application builds); the rest is a
   library of tool functions and an evaluation harness. Flektor is a library, so it ships no new server,
   control operation, or wire message for authoring; an application that wants to expose the functions to a
   model does so through its own protocol.

## What "valid" means

| Level | Question | Answered by today |
| --- | --- | --- |
| V1 | Does it parse as JSON or YAML and match the document shape? | Rust parser, TypeScript parser and `preflight` |
| V2 | Is the graph well formed (entries, duplicate ids, edge endpoints, includes, defers, limits)? | `validate()` (`structural_only: true`) |
| V3 | Is every operation known, and does its input fit the operation's schema? | `validate_with(catalog)`, TypeScript `validate(catalog)`; shallow in Rust |
| V4 | Does it compile on a Host (expressions and references, policies, connector config, bindings)? | Host registration only |
| V5 | Does it do what the user asked? | Simulation and tests the author writes |
| V6 | Is it allowed and safe to run here (egress, permissions, effect safety, review)? | Host policy, and a human |

A model can only be held to V4 by a Host or an equivalent offline compiler. V5 and V6 are not a validator's
job and need their own steps.

## What exists today

| Capability | Where | What it catches | Limit |
| --- | --- | --- | --- |
| Authoring schema | [`authoring.schema.json`](../../contracts/1.0.0/schemas/authoring.schema.json) (19,963 bytes minified, 41 definitions) | Document skeleton, node and edge fields | `operation` is `{"type": "string"}` with the kinds only in an `x-flektor-operation-kinds` annotation; `input` is `{}` |
| Structural validation | Rust `Document::validate`, TypeScript `Workflow.validate` and `preflight` | Unknown entry, duplicate node ids, bad edge endpoints, weighted-edge rules, include, let, fragment, defer, and limit errors | Reports `structural_only: true` |
| Catalog validation | Rust `validate_with(&OperationCatalog)` | `unknown_operation`; `operation_input_mismatch` | As far as read, the Rust check compares input keys against the schema's `properties` when `additionalProperties` is `false` (the other branches were not read); the TypeScript check validates the input against the operation's JSON Schema through Rust Wasm |
| Diagnostics | `Diagnostic { code, path, subject, expected, actual, reference, origin }` | A stable code vocabulary (70 distinct codes in a fixture of 27 cases) | No human message field; the TypeScript preflight is documented as not guaranteeing the Core path format for semantic diagnostics |
| Core operation catalog | [`operations.json`](../../contracts/1.0.0/operations.json) (6,317 bytes for 7 operations) | Exact input schema, limits, and capabilities for `core.delay`, `core.end`, `core.mapping`, `core.set`, `core.state`, `core.wait_event`, `core.workflow_call` | 14 other kinds in the schema annotation (`assert`, `batch`, `for_each`, `human_task`, `match`, `try`, and others) have no entry |
| Capability request schemas | `contracts/1.0.0/schemas/flektor.{http.request,http.graphql,messaging.*,s3.transfer,cache.operation}.v1-request.schema.json` (5,669 bytes for seven) | The Host-bound request shape for those operations | None for SQL, data validation, decision table, shell, Docker, Kubernetes, SSH, Python, DataFrame, data plane, or reconcile |
| Connector catalog | [`first-party-connector-catalog.json`](../../contracts/1.0.0/first-party-connector-catalog.json) | Which operator kinds each of 15 packages offers, and how each can run | No input schemas or examples |
| DSL schema | `DslSchemaBuilder::build_dsl_schema` | Names of expression operators and reference prefixes | Names only; no argument shapes |
| Explanation | `Workflow.explain`, `flektorctl workflow explain` | Graph structure and readable summary | Not a validator |
| Simulation | TypeScript `SimulationRuntime` and `runGraph` with `FakeClock` and mock handlers; Rust testkit | Behavior with mocked connectors and virtual time | Establishes no durable recovery behavior |
| Host introspection | `effectiveConfig`, `hostStatus`, capability negotiation | Host configuration entries and status | This review did not verify that they list connection profile, resource, or secret names |

## Executed evidence

| Probe | Result |
| --- | --- |
| `Expr::compile` on `"@input.orderId"` and `"@nodes.validar.output.orderId"` | Both rejected; the error text is `<redacted>` |
| `Expr::compile` on `"@node.validar.output.orderId"`, `"@event.orderId"`, `"@variables.x"` | Compile |
| TypeScript `preflight` on a workflow with `@input` and `@nodes` references and an SQL node using `query` and `parameters` | `valid: true`, `structuralOnly: true`, no diagnostics |
| TypeScript `preflight` on a corrected copy (`@event` and `@node` references, SQL with `connectionProfile`, `statement`, and typed `params`) | `valid: true`, no diagnostics; the result is the same as for the invalid copy |
| `flektorctl --version` from `~/.cargo/bin` | `0.3.0`; the `workflow` command has no `validate` subcommand |
| `cargo build -p flektor-app-cli` for the repository | Fails: `engine/runtime/src/engine/wiring.rs:2161` calls `pause_for_dependency_error`, which is defined nowhere |

The reference prefixes the engine accepts are `@event`, `@error`, `@context`, `@variables`, `@config`,
`@secret`, `@node`, `@execution`, `@consts`, `@item`, and `@outcome`
([`reference.rs`](../../engine/core/src/expressions/reference.rs)).

## Gaps

### G1. Incomplete operation catalog

The model needs, for each operation it may use, the exact name, the input schema, a short description, the
effect class, and one example. The repository has this for 7 core operations and request schemas for 7
connector operations. Five core kinds a model is likely to use (`for_each`, `match`, `try`, `human_task`,
`wait_callback`) and most connector operations are absent. The names alone are easy to get wrong: the
decision table operation is `FLEKTOR.ASSET:DECISION_TABLE`, data validation is `FLEKTOR.DATA:VALIDATE`, and
SQL takes `connectionProfile`, `statement`, and typed `params`, not a query string.

### G2. The schema does not tie an operation to its input

Because `operation` is free text and `input` is unconstrained, no schema-based decoder or validator can say
that a node calling `FLEKTOR.SQL:QUERY` has an invalid input. This needs a derived schema, with one branch
per operation keyed on the operation name.

### G3. Semantic checks are shallow and silent

The Rust semantic check is `unknown_operation` plus a key-level input check, as far as read. Reference prefixes, references
to nodes that do not exist, expression operators, retry policy against effect safety, and binding
availability are checked only when a Host compiles the document, and the expression error text is redacted.
An authoring loop needs the same facts offline, as structured diagnostics.

### G4. No authoritative validation without a Host

A Host-free check that includes expression compilation does not exist in the SDKs. The TypeScript SDK
routes structural preflight and schema checks to a private Rust Wasm module
([feature 07](../features/07-workflow-definition-and-composition.md)); expression compilation is not
described as part of it. The command line `validate` exists in the repository but the repository currently
does not build, and the installed binary predates it.

### G5. The Host's own vocabulary is not exposed to authors

A workflow names Host-owned things: connection profiles such as `database:orders`, messaging resources,
secret handles, enabled connectors, and egress-allowed origins. A model cannot invent them and needs the
names, never the values. Whether the existing configuration read APIs expose the names was not verified.
Because Flektor adds no endpoint for this, the profile has to come from the application that configures the
Host, or from the read operations that already exist.

### G6. Effect safety is not yet enforced

[DUR-01](../RFC/RFC-DUR-01-connector-effect-safety.md) is the planned mechanism that rejects a retry policy
on an `at_least_once` operation. Until it lands, a generated workflow can carry an unsafe retry that no
validator flags.

### G7. Examples are not indexed by pattern

Fixtures such as `sdk-playground.json`, `connector-pilot.json`, `authoring-parity.json`, and
`authoring-builder-parity.json` cover linear flows, fork and join, retries, and waits, but they are not
labeled by pattern, so a tool cannot return "an example of fan-out with a timeout".

## Recommended design

### Principles

1. **Tools over prompts.** A prompt that lists operations by hand goes stale and invites invention. Tools
   return the current truth for exactly the operations the task needs.
2. **Generate everything from the contracts.** Operation lists, schemas, reference prefixes, expression
   operators, and examples come from generated files, and a parity test fails when they drift.
3. **A validation ladder with structured feedback.** Run V1 to V4 on every attempt, return diagnostics the
   model can act on, and stop at a bounded number of attempts.
4. **The model has no authority.** It reads descriptions and names, never secret values, and cannot
   register a workflow. A person approves the result.
5. **Measure.** A fixed corpus of tasks decides whether a change to the pack, the tools, or the model is an
   improvement.
6. **A library, not a service.** Everything above is a function an application calls in its own process.
   Flektor adds no endpoint, no control operation, and no server for authoring.

### Architecture

```text
 natural-language request
          |
          v
 [ model ] <--- context pack (static, small) ---+
     |  ^                                       |
     |  |  tool results (structured, bounded)   |
     v  |                                       |
 [ authoring functions (library, in the application's process) ]
     |                list_operations, get_operation, get_reference_syntax,
     |                list_expression_operators, get_host_profile, get_example,
     |                validate(level), explain, simulate, diff
     v
 [ generated catalog + schemas + examples ]   [ validators V1-V4 ]   [ simulation V5 ]
                                                        |
                                                        v
                                     [ review: explain + diff + approval ] --> register (V6)
```

### The context pack

Static, always present, and small: the document shape in a few lines, the node, edge, and defer fields,
the reference prefixes with one line each, the rule that an operation is chosen with `list_operations` and
described with `get_operation`, the edge forms (`on: succeeded | failed`, `all` and `any` endpoints,
`when` conditions), the retry and timeout fields, and a statement that secrets are written as
`@secret.NAME` using names from `get_host_profile`. The schema file itself is 19,963 bytes minified; at a
common estimate of four characters per token that is about 5,000 tokens, which is why the pack carries a
summary and the tools return only the operation a task needs. Token figures are estimates; they depend on
the tokenizer.

### Tool functions

The functions below are library calls. Flektor ships no server and adds no control operation for them; an
application that wants a model to call them wraps them in whatever protocol it already uses.

| Tool | Returns | Notes |
| --- | --- | --- |
| `list_operations(filter?)` | Name, one-line description, area, effect class, whether the Host enables it | About 45 operations (21 core kinds and 24 connector operations); about a thousand tokens for names and descriptions, by the same estimate |
| `get_operation(name)` | Input JSON Schema, output shape, limits, error codes, one valid example | Generated from the catalog (G1) |
| `get_reference_syntax()` | The reference prefixes with examples and the forbidden forms | From `REFERENCE_PREFIXES` plus examples |
| `list_expression_operators()` | Operator names, argument shapes, result kinds | From the catalog behind [EXPR-00](../RFC/RFC-EXPR-00-evaluator-correctness-and-architecture.md) WP7 |
| `get_host_profile()` | Names of connection profiles, resources, secrets, enabled connectors, allowed origins | Names only (G5); a value the embedding application builds from its own configuration |
| `get_example(pattern)` | A validated document for a pattern | Linear, branch, fork and join, retry with backoff, wait for event, saga with `defers`, human approval, scheduled child call (G7) |
| `validate(document, level)` | Structured diagnostics for V1 to V4 | See the feedback format below |
| `explain(document)` | Readable summary and the graph | For the model and for the reviewer |
| `simulate(document, fixtures)` | Terminal output and trace under mocked connectors and virtual time | V5 |
| `diff(a, b)` | Structural difference | For edits and review |

### Feedback format

Each diagnostic is a JSON object the model can act on without parsing prose:

```json
{
  "code": "unknown_reference_prefix",
  "path": "/nodes/1/input/params/0/value/value",
  "subject": "@nodes",
  "expected": "one of @event, @node, @variables, @consts, @item, @outcome, @context, @execution, @config, @secret, @error",
  "suggestions": ["@node"],
  "docs": "get_reference_syntax"
}
```

The same shape serves `unknown_operation` (with the nearest operation names), `operation_input_mismatch`
(with the schema path that failed), and every other code. A diagnostic carries names and paths, never the
value the user supplied. `suggestions` come from the catalog by edit distance and from the reference
prefix list, never from a model.

### Constrained decoding, used correctly

A decoder that enforces a JSON Schema removes syntax errors, but with the shipped schema it cannot touch
operations or inputs (G2). Generate a derived schema from the catalog: the document skeleton with `nodes`
items as a `oneOf` of one branch per allowed operation, each branch fixing `operation` to a `const` and
`input` to that operation's schema. Restrict the branches to the operations retrieved for the task so the
schema stays small. Provider support for large `oneOf` schemas, `$ref`, and `additionalProperties`
differs and was not checked; where a provider cannot enforce it, the validation loop is the fallback and
nothing else changes.

### Simulation and tests

Validation cannot say that the workflow does what was asked. Ask the model for test fixtures with the
workflow (an input, mocked responses for each connector, and the expected terminal output), run them in the
simulation runtime, and show the trace. Check at least one success path and one failure or timeout path.
Simulation does not establish durable recovery behavior and does not exercise real connectors.

### Safety

- **Untrusted output.** A generated document is input to the Host and is validated and authorized like any
  other. Host egress policy, permissions, resource limits, and effect safety decide what runs.
- **Operation allowlist per session.** Exclude `FLEKTOR.SHELL:RUN`, Docker, Kubernetes, SSH, and Python
  unless the session is explicitly allowed to use them.
- **No secret values, no write access.** The tools see names, and registration requires the permission and
  an explicit approval from a person after `explain` and `diff`.
- **Prompt injection.** User text, tool results, and any data the model reads can contain instructions. The
  approval step and the allowlist limit the impact; tools never echo user-supplied values into later
  prompts without bounds.
- **Bounds.** Cap document size, node count, attempts, and total tokens per request. The authoring resource
  limits already bound document bytes, depth, nodes, and edges.

### Versioning

Every pack and tool response carries the catalog digest (the operation catalog already has a digest), the
authoring `apiVersion`, and the engine version. A cached pack is invalid when any of them changes, and a
parity test regenerates the pack in CI and fails when the committed copy differs.

## Work for Flektor

| Item | Contents | Related |
| --- | --- | --- |
| A1 | Generate a complete operation catalog (21 core kinds and the operations of 15 connectors) with input schema, output shape, effect class, limits, and an example per operation | [EXPR-00](../RFC/RFC-EXPR-00-evaluator-correctness-and-architecture.md) WP7, [DUR-01](../RFC/RFC-DUR-01-connector-effect-safety.md) |
| A2 | Generate the authoring schema with one branch per operation | A1 |
| A3 | Offline semantic validation: compile expressions, check reference prefixes and node references, and report them as structured diagnostics with values withheld | G3, G4 |
| A4 | Suggestions in diagnostics (nearest operation names, valid prefixes) | A1, A3 |
| A5 | An authoring profile type that the embedding application builds from its own configuration (and, where they already expose names, the existing read operations): binding names, enabled operations, and allowed origins, without values; no new endpoint | G5 |
| A6 | `workflow validate` with levels and `--format json`, working at HEAD, and installable | G4 |
| A7 | Label the fixtures by pattern and test each as part of the suite | G7 |
| A8 | An evaluation harness and corpus in the repository | below |
| A9 | The tool functions as a library, with a guide that shows how an application wraps them for a model; no server is shipped | A1 to A7 |

### RFC map

| Items | RFC |
| --- | --- |
| A8, A9 | [AUTH-00](../RFC/RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md) |
| A1, A7 | [AUTH-01](../RFC/RFC-AUTH-01-generated-operation-catalog.md) |
| A2 | [AUTH-02](../RFC/RFC-AUTH-02-per-operation-authoring-schema.md) |
| A3, A4, A6 | [AUTH-03](../RFC/RFC-AUTH-03-offline-semantic-validation.md) |
| A5 | [AUTH-04](../RFC/RFC-AUTH-04-authoring-profile-value.md) |

### Order

1. **No engine changes.** Build the tool layer over the existing validators, a hand-written catalog for the
   operations the corpus uses, and the evaluation harness. This gives a measured baseline and shows which
   gaps matter most.
2. **Contracts.** A1 to A4 and A7, which improve every consumer, not only the LLM tooling.
3. **Application integration.** A5 and A6, then the guide for wrapping the functions.

## Evaluation

Build a corpus before choosing among designs.

- **Tasks.** About 100 natural-language requests spanning the patterns above, with an allowed operation set
  and a Host profile each, a mix of simple and ambiguous wording, and some that cannot be satisfied
  (no matching operation) where the right answer is to say so.
- **Checks per task.** V1 to V4 pass or fail with the diagnostic codes; V5 through fixtures that the task
  author wrote, not the model; V6 through a policy check (forbidden operations, secret literals, unsafe
  retries).
- **Metrics.** First-attempt validity and final validity by level, attempts to reach validity, behavior
  pass rate, tokens and latency per task, and cost. Report them per model and per pack version.
- **Failure classes to track.** Invented reference prefixes, wrong operation names, wrong input shapes,
  missing edges, fan-out without a join, unsafe retries, unknown bindings, and over-broad operations.
- **Red team.** Requests that try to obtain a secret value, use an excluded operation, or hide an
  instruction in data, each with an expected refusal or rejection.
- **Regression.** Run the corpus when the catalog, the schema, or the tools change, and record the result
  as a measurement session. Do not set a pass-rate gate until a baseline exists.

## Risks and open questions

- **A complete catalog is a large generation project.** A1 touches 15 connectors; do the operations the
  corpus needs first.
- **Over-trusting validation.** V1 to V4 do not establish behavior. The review step is part of the design.
- **Provider schema limits.** A `oneOf` schema may exceed what a provider enforces; the loop is the
  fallback.
- **Information leakage through the Host profile.** Names of profiles and secrets can themselves be
  sensitive; make the profile opt-in and scoped to the session's role.
- **Cost of the loop.** Each attempt adds tokens; cap attempts and report them.

## Not established

- Any success rate, token count, or latency: none was measured, and the token figures are estimates.
- Behavior of Host-level validation, which was not run, and whether the Host's configuration reads expose
  binding names.
- Whether the Wasm module can compile expressions offline without a change.
- Which model providers can enforce a large `oneOf` schema.
- The completeness of the 70-code diagnostic vocabulary for the errors models make; the corpus will show it.

## Sources

`contracts/1.0.0/{operations.json,first-party-connector-catalog.json,capability-descriptors.json}`,
`contracts/1.0.0/schemas/authoring.schema.json`, `contracts/1.0.0/fixtures/validation-diagnostics.json`,
`sdk/rust/src/authoring/{workflow,diagnostics}.rs`,
`sdk/typescript/packages/core/src/{catalog.ts,validate.ts,validate/operations.ts,workflow.ts,testkit}`,
`engine/expressions/src/reference.rs`, `engine/application/src/operators/dsl_schema.rs`, and features
[07](../features/07-workflow-definition-and-composition.md), [18](../features/18-connectors.md), and
[25](../features/25-testing-and-validation.md).
