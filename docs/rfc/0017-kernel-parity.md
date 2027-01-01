# RFC 0017 — Kernel documents, expressions and callback types

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0012](0012-compatibility.md)

## Evidence and ownership

The public workflow encoder uses camelCase while the kernel path serializes raw input. Earlier Wasm
probes rejected the public round trip and accepted a snake_case equivalent. Application function
types permit promises even though the binding rejects async evaluation. The full Rust catalog had
211 examples, of which 192 evaluated under Wasm. Eighteen needed collection-local references and one
needed a secret. Decimal was absent from the narrower authoring inventory. These are profile
observations, not 19 equivalent defects.

- [engine/core/src/kernel/profile.rs](../../engine/core/src/kernel/profile.rs)
- [engine/core/src/kernel/run.rs](../../engine/core/src/kernel/run.rs)
- [engine/core/src/kernel/wasm_binding.rs](../../engine/core/src/kernel/wasm_binding.rs)
- [engine/core/src/expressions/catalog.rs](../../engine/core/src/expressions/catalog.rs)
- [sdk/typescript/packages/kernel/src/index.ts](../../sdk/typescript/packages/kernel/src/index.ts)
- [sdk/typescript/packages/kernel/src/types.ts](../../sdk/typescript/packages/kernel/src/types.ts)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Normalize at the document boundary. Recursive key rewriting changes user data. Budget nested collection work using the existing evaluator and avoid retaining host callbacks after disposal.

[kernel expressions](0.2.0/inventories/kernel-expressions.md) · [operations](0.2.0/inventories/operations.md) · [typescript api](0.2.0/contracts/typescript-api.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Introduce a shared conversion at the authoring boundary. Accept legacy kernel documents and public
documents with a single unambiguous shape. Reject conflicting aliases with an exact path. Preserve
operation identity, entry, response node, expression values and schema validation. Avoid recursive
casing of user payloads. Compare the compiled graph and emitted calls in Rust and Wasm. Do not
change canonical persisted bytes.

Add a strict synchronous expression-function helper and object-only completion helper, leaving async
external handlers usable. Preserve existing broad signatures as deprecated compatibility paths with
early diagnostics. Generate a support table from the actual features. Allow item and accumulator
only inside their legal lexical scopes after deterministic and budget tests. Keep external secret
access excluded from host-free interpretation. Report profile restrictions before execution.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const document = Workflow.fromJSON(publicGraph).toJSON()
const compiled = await compileDefinition(document, { operators })
try {
  const result = await runToCompletion(compiled, input, { executionId: "e1", now })
  expect(result.output).toEqual(expected)
} finally { compiled.dispose() }
```

## Implementation changes

### PR 17A

[Implementation and regression case](0.2.0/pull-requests/17A.md)

After 12B. Branch suggestion — `feat/020-kernel-parity-a`.

Implement the document conversion and shared paired fixtures including ambiguous aliases, payload
keys, invalid schemas and wrong function arity.

### PR 17B

[Implementation and regression case](0.2.0/pull-requests/17B.md)

After 17A. Branch suggestion — `feat/020-kernel-parity-b`.

Enforce lexical scope and callback shape in the owning profile and SDK helpers. Generate
availability per build and compare evaluated outputs and stable errors across the full example
inventory.

### PR 17C

[Implementation and regression case](0.2.0/pull-requests/17C.md)

After 17B. Branch suggestion — `feat/020-kernel-parity-c`.

Cover manual and automatic stepping, logical time, deterministic ordering, duplicate and late
completion, cancellation, bounded recursion and disposal in installed Wasm and native Rust.

## Acceptance and rollback

Require matching values with the same clock, decimal feature and application functions. A denied
reference must fail with a precise diagnostic. Preserve the v1 pure allowlist. Gate changes to
profile semantics through contract review and retain old input fixtures.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-core --features kernel --test kernel_v1
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
