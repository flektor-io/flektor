# RFC OSS-03 · Make the first workflow runnable before and after release

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [Rust guide](../getting-started/rust.md) and [TypeScript guide](../getting-started/typescript.md) direct users to packages that were absent at review. Both use the same [order definition](../../examples/quickstart/workflow.yaml). A successful workspace test can hide missing registry dependencies.

## Starting point

- **First task** — Reproduce both installations in clean directories.
- **Required inputs** — [OSS-17](RFC-OSS-17-scope.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Derive a two-column availability table from the approved product scope. For each SDK distinguish a local source rehearsal from a public installation. Keep a visible pending state for missing packages. Never point a stable example at a mutable development branch.
2. Before release build against a pinned checkout. For Rust use a temporary external project with a controlled local SDK path. For TypeScript stage the real SDK tarball and matching optional native package. Record the exact build requirements separately from consumer prerequisites. Keep production manifests free of local overrides.
3. After promotion run the same example outside the repository using only anonymous public dependencies. Start with Bun, offer the independent Node.js path and qualify Rust only after its dependency chain is available. Keep [the verifier](../../scripts/internal/verify_quickstarts.py) explicit about source versus registry mode.
4. Register, run and close a local stateless workflow. Resolve the YAML relative to the example in both source and built layouts. Include a diagnostic for a missing runtime, unsupported target or absent package. Link [DOCS-02](RFC-DOCS-02-first-workflow.md) for the shared tutorial.

## Acceptance and evidence

Assert semantic equality with `{"orderId":42,"status":"processed"}` and clean process exit. Run with empty caches and without workspace links. Remove one runtime and ensure the guide explains the failure. Measure time to first result with prerequisites installed. Five minutes is a usability target, not a published guarantee.

## Failure and recovery

If a public test fails, keep the verified source path and mark the affected registry route unavailable. Never silently replace a failing published dependency with a checkout or a cached package.

## Implementation record

Recorded on 2026-12-23.

| SDK | Local source rehearsal | Public installation |
| --- | --- | --- |
| TypeScript with Bun or Node.js | Passed with packed files on Linux x64 | Pending: the packages do not exist |
| Rust | Passed, see [DOCS-02](RFC-DOCS-02-first-workflow.md) | Pending: crates.io is deferred after the first release |

`scripts/conformance/consumers/smoke_typescript_consumer.py` is new. It serves the packed SDK and native
package from a registry on the loopback interface, and then uses the commands of the guide in a temporary
directory with empty caches. It checks the output, the exit status, and the message after the native
package is removed. The installation has no workspace link and no manifest override.

The run used a container without a network. The third-party packages came from an installed copy, so the
files of the public npm registry were not checked.

First run 517 ms with Bun and 558 ms with Node.js, without toolchain and package installation. The Rust
build takes longer; DOCS-02 has its time.

**Pending.** After publication, run the commands of both guides against the public registries. The packed
files are a required argument of this verifier, so it cannot present a local result as a public one.
