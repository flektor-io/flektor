# RFC PLUGIN-03 · Choose a local operation, worker or installed plugin

**Proposed · P0 · Plugin SDK, Host and developer guides**

## Context and problem

Flektor can extend a workflow with a handler embedded by the application, an operation
served by a remote worker or an installed package. [The plugin contract](../../plugins/api/README.md)
owns descriptors and invocation services. [Remote workers](../features/20-host-workers-and-remote-execution.md)
use leased activations. [The trust model](../security/plugin-trust-model.md) distinguishes
trusted native sidecars, supported Linux enforcement and Wasm capability limits.
Distribution format, execution location and isolation are different decisions.

## Starting point and prerequisites

**First task** — Implement one example specification across three execution models.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Inventory real Rust and TypeScript entry points. Build a decision table covering
   authoring effort, release unit, trust, credentials, cancellation, deployment,
   effect classification and availability. Mark missing APIs as proposed.
2. Specify a small namespaced echo operation with one schema and identical success
   and error fixtures. Demonstrate a local typed handler first, a worker with declared
   slots second, and a packaged provider last. Use [the connector guide](../guides/write-a-connector.md)
   for the descriptor and provider split. Label examples unavailable on a given platform.
3. Describe how externally visible effects change the example: idempotency, retry,
   unknown outcome, reconciliation and tenant authorization. Keep credentials in
   mediated services. Explain why a process boundary alone does not establish trust.
4. If ergonomics need a helper, generate the same validated descriptor internally.
   Review API defaults separately. Keep existing operation identity and error mapping.

## Acceptance criteria

Verify each runnable example against common input and output fixtures. Exercise a
missing permission, unsupported isolation, cancellation and wrong tenant. Confirm a
worker cannot finish a stale activation and a development install cannot be mistaken
for verified registry provenance. Give authors a short selection guide with explicit
unsupported cases.

## Scope and rollback

Ship the capability guide even if an API convenience is rejected. Do not grant new
default permissions, bypass the manager or introduce an additional execution engine.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
