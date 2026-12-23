# RFC PLUGIN-03 · Choose a local operation, worker or installed plugin

**Implemented · P0 · Plugin SDK, Host and developer guides**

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

## Implementation record

`sdk/rust/tests/extension_levels.rs` runs one operation with the fixtures of
`sdk/rust/tests/fixtures/extension-levels.json`: two results, two invalid inputs, and one operator error.

| Model | How the test runs it |
| --- | --- |
| Local | Calls the typed handler directly |
| Worker | Connects `ActivationWorker` with one slot to a loopback Host and completes leased activations |
| Package | Starts the package with `SidecarLauncher` in another process and calls it over the plugin protocol |

The four tests pass on Windows. One of them only serves the package when another test starts it.

The negative cases already had tests, and they pass on Windows (8 Host tests and 3 Runtime tests):

| Case | Test |
| --- | --- |
| Missing permission | `host_secret_resolution_requires_token_window_handle_and_permission`, `resolver_rejects_artifact_permissions_missing_from_project_grants` |
| Unsupported isolation | `isolated_policy_rejects_unsupported_platform_even_in_development_mode`, `sidecar_policy_rejects_untrusted_before_process_listener_or_directory_creation_on_trusted_only_platforms` |
| Cancellation | `broker_sends_cancel_when_activation_request_is_dropped`, `broker_sends_cancel_when_activation_deadline_expires` |
| Wrong tenant | `absent_allow_set_inherits_only_for_the_configured_default_organization` and two more in `tenant_operator_authorization.rs` |
| Stale activation | `replacement_worker_reconciles_manifest_and_fences_the_old_stream` |
| Development install | `host_catalog_rejects_local_unverified_packages` |

### Findings

- A package replaces the message of an operator error with a general text. The error code is kept.
- The idempotency key of a worker activation contains the attempt number, so it changes when the engine
  retries the node. `Invocation.idempotency_key` does not. The guide explains how to build a stable key.

No helper or new default was added.
