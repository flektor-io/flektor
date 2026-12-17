# RFC EXPR-05: Application expression functions

**Status:** **Implementation complete (2026-12-12).** Shared `$call` conformance passes in the
kernel, Rust Host, and TypeScript managed Host in both isolation modes. Windows and exact-SHA release
evidence remain pending CI. The benchmark matrix is omitted under the session direction to skip
performance work; no performance claim is made.

**Priority:** **P2**.

**Owners:**

- `engine/expressions`: `$call`, the function resolver seam, the catalog, and budgets.
- `engine/application`: validation and the authoring profile.
- `engine/runtime`: asynchronous resolution and journaling.
- `sdk/rust` and `sdk/typescript/packages/sdk`: registration.
- `contracts/1.0.0/schemas`.
- [Feature 03](../features/03-values-types-and-serialization.md) and
  [feature 24](../features/24-versioning-compatibility-and-contracts.md).

The expressions owner and the runtime owner review it.

**Source analysis:** an adopter's existing workflow service calls application functions written in
TypeScript from inside templates and formulas. [SDK-10](RFC-SDK-10-flektor-kernel.md) WP8 lets the
kernel call such functions. This RFC adds the same capability to the full runtime, so that a
definition using them stays valid in both. The owner approved this on 2026-12-02.

**Code baseline:** `61acab4c` (2026-12-01).

**Dependencies:**

- [EXPR-00](RFC-EXPR-00-evaluator-correctness-and-architecture.md): budgets and the operator
  catalog.
- [AUTH-04](RFC-AUTH-04-authoring-profile-value.md): the authoring profile.
- [SDK-10](RFC-SDK-10-flektor-kernel.md).
- Feature 24.

## How to use this RFC (read first)

Read these first:

- [AGENTS.md](../../AGENTS.md).
- Feature 03, especially the operator catalog and `$math`.
- `engine/expressions/src/env.rs`, `engine/expressions/src/plan/durable.rs`, and
  `engine/expressions/src/catalog.rs`.

Expression results take part in replay. Any new source of values must be deterministic or journaled.

## Summary

The RFC adds one operator, `$call`, which invokes a function that the application registers by name:

```json
{"$call": {"fn": "app.frenchInstallment", "args": ["@event.amount", "@consts.monthlyRate", "@event.term"]}}
```

- **Declaration.** A definition declares the functions it uses. The Host must have every declared
  function registered with the same name, version, and arity before the definition can be
  registered.
- **Functions are pure.** They take JSON, return JSON, and must not do I/O, read time, or use
  randomness. Work that needs I/O stays a node.
- **The evaluator stays synchronous and I/O-free.** It asks a resolver for each call's result.
  - The kernel answers synchronously.
  - The runtime may answer asynchronously: the evaluator stops, the runtime performs the missing
    calls, and evaluation reruns with the results memoized.

## Evidence

- **The operator catalog is closed.** It is generated from `operator_catalog!` in
  `engine/expressions/src/catalog.rs`, and every catalog example must compile and evaluate (tests
  in the same file).
- **The evaluation environment has no hook for application code.** `Env` in
  `engine/expressions/src/env.rs` holds event, context, outputs, variables, config, constants,
  execution, and item references only.
- **TypeScript application callbacks are asynchronous and may cross a process boundary.**
  `defineHostOperator` handlers run in the parent application through the PortBridge (feature 33,
  "Equivalence and evidence"). A synchronous callback from an engine worker into Node would block a
  worker and, in process mode, cross a process boundary for each call.
- **The runtime already depends on deterministic replay of expressions.** The durable plan records
  the engine semantics version (`engine/expressions/src/plan/durable.rs`).

## Goals and non-goals

Goals:

- A single `$call` syntax accepted by the kernel and by every Host.
- Functions registered in Rust or TypeScript, validated offline through the authoring profile.
- Deterministic replay, even if a function implementation changes.
- Bounded cost: limits on calls per evaluation, argument and result bytes, and call duration.

Non-goals:

- Function source code inside definitions. Definitions only reference functions by name.
- Asynchronous I/O inside expressions. Use an operation node.
- Overriding or shadowing catalog operators.

## Decided design

### WP1. Declaration and syntax

**Definition declaration.** Add an optional top-level `functions` array to the authoring document:

```json
"functions": [
  {"name": "app.frenchInstallment", "version": "1", "args": 3,
   "argsSchema": [{"type": "number"}, {"type": "number"}, {"type": "integer", "minimum": 1}],
   "resultSchema": {"type": "number"}}
]
```

- **`name`** must match `^[a-z][a-z0-9_]*(\.[a-zA-Z][a-zA-Z0-9_]*)+$`. The first segment is a
  namespace, and the `flektor` and `core` namespaces are reserved.
- **`version`** is a non-empty string chosen by the application.
- **`args`** is the arity, from 0 to 16.
- **`argsSchema` and `resultSchema`** are optional JSON Schemas, checked at run time under the
  existing JSON Schema profile.

The declaration is part of the canonical definition and its hash.

**Operator.** `$call` takes an object with:

- `fn`: a string literal that names a declared function;
- `args`: an array whose length equals the declared arity.

Arguments are expressions and are evaluated left to right before the call. `$call` is pure from the
evaluator's point of view. Its result kind is `any`.

**Validation (offline and at registration).** These are diagnostics:

- an undeclared `fn`: `FLEKTOR.EXPR.FUNCTION_UNDECLARED`;
- an arity mismatch: `FLEKTOR.EXPR.FUNCTION_ARITY`;
- a non-literal `fn`: `FLEKTOR.EXPR.FUNCTION_NAME_DYNAMIC`;
- a declared function that is not in the authoring profile's function list, when one is given:
  `FLEKTOR.EXPR.FUNCTION_UNAVAILABLE`.

### WP2. Resolver seam in `engine/expressions`

Add a resolver to `Env`:

```rust
pub trait FunctionResolver {
    fn resolve(&self, call: &FunctionCall<'_>) -> FunctionAnswer;
}
pub struct FunctionCall<'a> { pub name: &'a str, pub version: &'a str, pub args: &'a [Value], pub key: CallKey }
pub enum FunctionAnswer { Ready(Value), Failed(FunctionFailure), Missing }
```

- **`CallKey`** is the SHA-256 of the canonical JSON `[name, version, args]`. Identical calls in one
  evaluation share a key.
- **`Missing`** makes the evaluation stop with `ExprError::FunctionsPending(Vec<FunctionCall>)`,
  which carries every distinct missing call found so far. Evaluation continues past a missing
  call, using a null placeholder, only to discover independent calls. Conditional operators (`$if`,
  `$switch`, `$coalesce`, `$default`, `$all`, `$any`) do not evaluate past a missing condition.
- **`Failed`** becomes `FLEKTOR.EXPR.FUNCTION_FAILED`, with the function's stable `code` when it
  provides one.
- **The default resolver** answers `Failed(FUNCTION_UNREGISTERED)`, so existing callers are
  unaffected.

**Budgets.** These are added to `EvaluationLimits`:

- `max_function_calls` per evaluation (default 64);
- `max_function_arg_bytes` and `max_function_result_bytes` (default 256 KiB each);
- `max_function_rounds` (default 8; see WP3).

Results count against the existing output-byte budget.

### WP3. Runtime resolution and journaling

**Registry.** A Host holds a registry of functions keyed by name and version. Registering a
definition fails with `FLEKTOR.EXPR.FUNCTION_UNREGISTERED` when a declared function, its version, or
its arity is missing from the registry.

**Evaluation loop.** When the runtime evaluates a node input, an edge `when`, or an output
expression:

1. Evaluate with a resolver backed by a per-evaluation memo table.
2. On `FunctionsPending`, invoke the missing functions concurrently through the registry, with the
   per-call timeout (`functionCallTimeoutMs`, default 100 ms). Store the results in the memo, then
   evaluate again.
3. Stop after `max_function_rounds` with `FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED`.

Rerunning is correct because the evaluator is pure and every completed call is memoized. The cost
is one extra evaluation per dependency level between calls, not per call.

**Journaling.** The memo table of a successful evaluation is recorded with the event that consumed
it:

- for a node input, with the node start record;
- for an edge condition, with the transition record;
- for an output expression, with the node completion record.

Each entry holds the call key, the function name and version, and the result. On replay, the
resolver answers from the recorded table and never calls the application. A replayed evaluation
that needs a call missing from the table fails with `FLEKTOR.EXPR.FUNCTION_REPLAY_DIVERGED`. Stateless
executions do not record the table.

**Bound on records.** Recorded results count against the execution's retained-payload budget
(CAP-00).

### WP4. Registration APIs

- **Rust:**

  ```rust
  builder.expression_function("app.frenchInstallment", "1", 3,
      |args: &[Value]| -> Result<Value, FunctionFailure> { ... })
  ```

  The function is a synchronous `Fn + Send + Sync`, called inline on the engine worker. A call that
  exceeds `functionCallTimeoutMs` fails the evaluation. Long-running work belongs in a node.
- **TypeScript Host:**

  ```ts
  app.functions.register({ name: 'app.frenchInstallment', version: '1', args: 3,
                           fn: (p, r, n) => p * r / (1 - (1 + r) ** -n) })
  ```

  Calls travel through the PortBridge in batches: one message carries every missing call of one
  round. The function may be synchronous or return a promise. A promise is accepted, but functions
  must still be pure.
- **Kernel (SDK-10 WP8):** `compileDefinition(json, { functions })` with synchronous JavaScript
  functions only. The kernel resolver answers `Ready` directly, so no rerun is needed.
- **Authoring profile:** an optional `functions` list (name, version, arity, schemas). It lets
  offline validation report `FUNCTION_UNAVAILABLE` without a Host.

### WP5. Documentation

- Feature 03 adds `$call` to the operator catalog, with its declaration and its limits.
- Feature 24 records the `functions` field, the error codes, and the journal entry as contracts.
- Feature 16 describes the evaluation loop and replay behavior.

## Implementation guide

1. **Catalog (WP1).**
   - Add `$call` to `operator_catalog!` in `engine/expressions/src/catalog.rs`. Give it a catalog
     example that uses a test resolver, and adjust the example test to install it.
   - Add the `functions` schema to `contracts/1.0.0/schemas/` and the authoring document types.
   - Regenerate the contracts, the TypeScript builders, and the DSL as described in
     [scripts/README.md](../../scripts/README.md).
2. **Resolver (WP2).**
   - Add `FunctionResolver` and the related types in `engine/expressions/src/function.rs`.
   - Add a `functions: &dyn FunctionResolver` field to `Env`, defaulting in `Env::empty()`.
   - Evaluate `$call` in `engine/expressions/src/plan/operator_eval.rs`.
   - Implement the pending-call collection and the short-circuit rules.
   - Add unit tests for nesting, duplicates, conditionals, failures, and budgets.
3. **Validation (WP1).** Add the diagnostics to the validator in `engine/application/src/validate/`,
   and the profile function list to the authoring profile type.
4. **Runtime (WP3).**
   - Add the Host function registry.
   - Wrap the places where the runtime resolves node inputs, edge conditions, and output
     expressions with the evaluation loop.
   - Record the memo table in the journal events named in WP3, and add a replay resolver.
   - Add a recovery test that changes a function's implementation between the crash and the
     replay, and verify that replay uses the recorded result.
5. **SDKs (WP4).**
   - Rust: builder method and public API baseline.
   - TypeScript: `app.functions`, with a batched PortBridge message type.
6. **Conformance.** Add `$call` cases to the SDK-10 kernel corpus. The same definitions and
   functions must give identical results in the kernel, a Rust Host, and a TypeScript Host in both
   managed modes.

## Validation

- Unit tests and the conformance corpus (implementation guide step 6).
- A replay test with a changed function implementation (step 4).
- Benchmarks:
  - an expression with 10 independent calls and one with a 3-level dependency chain, in the Rust
    Host, the TypeScript in-process Host, the TypeScript process Host, and the kernel;
  - a definition without `$call`, before and after, to show there is no regression.
- Checks:
  - `./scripts/check.sh contracts`
  - `./scripts/check.sh generated`
  - `./scripts/check.sh api`
  - `./scripts/check.sh`
  - `./scripts/check.sh docs`

## Implementation record (2026-12-06)

- The Rust expression evaluator, authoring validator/profile, Host resolver loop, durable memo fields,
  Rust SDK registration, and managed TypeScript Host registry are implemented. Host calls are
  bounded, batched by dependency round, and replay from journal entries without invoking the current
  application implementation.
- Focused Rust expression-function tests pass 8/8. Runtime start, transition/replay, input batching,
  and `WORKFLOW_CALL` output-map tests pass 4/4. TypeScript Host expression-function tests pass 3/3
  (4 assertions), and the SDK TypeScript typecheck passes.
- The authoring/profile schemas, contract bundle, Rust API snapshots, TypeScript declarations,
  expression builders, and generated manifest were regenerated from their source owners. The broad
  declaration-generation command stopped during the workspace TypeScript build because the pinned
  Wasm-kernel artifact is absent; the SDK bundle was then built directly with `tsdown` and its
  declaration baselines regenerated with the repository updater.
- SDK-10 WP8 owns the kernel implementation and shared Host/kernel `$call` corpus; no kernel parity
  result is claimed by this Host implementation. The four-lane benchmark matrix and clean packaged
  Wasm evidence remain pending. No performance improvement is claimed.
- `./scripts/check.sh contracts` verified that the versioned contract bundle matches its sources,
  then exited on the pre-existing message-text lint at
  `sdk/typescript/packages/authoring/src/simulate.ts:208`. `./scripts/check.sh generated` verified
  source-derived schemas, manifests, and Rust API snapshots, then stopped when the workspace build
  could not package the absent `sdk/typescript/.generated/wasm-kernel` artifact. The scoped SDK build
  and declaration-baseline updater passed. The full workspace suite is deferred until the RFC
  program's final validation; the documentation guard was skipped at the user's request.

## Implementation addendum (2026-12-12)

- Fixed the remote expression-function adapter to send its `resolveBatch` request as one positional
  PortBridge argument. The bridge decodes positional arguments from a JSON array; sending an object
  caused managed TypeScript Host executions to fail before the application callback ran.
- Added a TypeScript conformance test using the shared `application-function-01` fixture. The kernel
  and managed Host produce the expected `{ "value": 42 }` in both `in_process` and `process` modes.
- The Rust `TestSession` shared corpus test passes all 73 cases, including the same application
  function fixture. The focused TypeScript test passes 2 tests with 8 assertions, and the SDK
  typecheck passes.
- The focused Runtime check and asynchronous function-resolution test pass. Local packaged Host
  artifacts were rebuilt from source and used for both TypeScript isolation modes; those generated
  artifacts are ignored and are not part of the RFC commit.
- The four-lane benchmark matrix is intentionally not run for this session. Windows and exact-SHA
  release evidence remain CI gates.

## Compatibility and performance impact

The change is additive. A definition without `functions` hashes, validates, and evaluates as
before. The `Env` field and the journal entries are internal, and the journal entry is versioned
under feature 24. Evaluations that use `$call` in the TypeScript Host pay one PortBridge round trip
per dependency level.

## Risks and mitigations

- **Impure functions.** Purity cannot be enforced in the application. Replay never depends on it,
  because results are journaled, and the kernel and conformance documentation state the
  requirement. Results that differ between attempts only affect non-durable re-evaluation.
- **Functions become hidden I/O.** The per-call timeout and the batch limits bound the damage. The
  guidance is that anything with I/O is a node.
- **Definitions become tied to one application.** The declaration makes the dependency explicit, and
  registration fails fast instead of at run time.
- **Rerun cost for deep chains.** `max_function_rounds` bounds it. Deep chains should be split into
  `MAPPING` nodes.

## Rollback

Remove `$call` from the catalog and the `functions` field from the schema before release. After
release, a definition that declares functions is rejected with `FUNCTION_UNREGISTERED`, and
recorded journals keep their entries.

## References

- [SDK-10](RFC-SDK-10-flektor-kernel.md) WP8
- [`catalog.rs`](../../engine/core/src/expressions/catalog.rs),
  [`env.rs`](../../engine/core/src/expressions/env.rs),
  [`durable.rs`](../../engine/core/src/expressions/plan/durable.rs)
