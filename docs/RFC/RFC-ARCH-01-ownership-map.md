# RFC ARCH-01 · Make component ownership visible

**Proposed · P0 · Architecture and Rust package owners**

## Context and problem

Flektor runs workflow graphs from Rust and TypeScript. The SDK is the consumer facade.
The Host connects transports, providers and storage to Runtime. Runtime coordinates
execution and persistence. Core plans and interprets graphs. Contracts define shared
types and ports. The Plugin SDK is neutral and independent of engine implementations.

[Architecture](../../ARCHITECTURE.md) and [ADR 0001](../architecture/adr-0001-real-cargo-package-owners.md)
identify six directly compiled Rust packages. [The SDK overview](../../sdk/README.md)
still describes a removed assembly step. Publishable package ownership, supported API
and actual registry availability are three different facts. The existing documentation
can send a contributor looking for a nonexistent build step.

## Starting point and prerequisites

**First task** — Trace one order from SDK to storage.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Run `cargo metadata --no-deps --format-version 1` and compare package paths with
   the architecture table. Record each package name, owning source, public surface,
   allowed dependencies, forbidden dependency examples and smallest relevant check.
2. Trace [session creation and run](../../sdk/rust/src/client/session.rs) through
   [Host dispatch](../../hosting/src/embedded_host/control/execution.rs) to
   [reduction](../../engine/runtime/src/transition.rs). Draw separate dependency and
   runtime call diagrams. Explain callbacks through ports without reversing dependencies.
3. Establish the architecture table as the canonical map. Correct contradictory
   owner descriptions and link contributor entry points to it. Assign the CLI, native
   bridge, server and adapters composition responsibilities only. Keep application
   policy and connector clients out of Core. Record unresolved ownership explicitly.

## Acceptance criteria

Check all six paths and package identities. Give a reader four tasks without coaching:
find the owner of graph readiness, a PostgreSQL write, a plugin permission decision and
a public SDK export. Each should have one primary owner and a relevant test entry point.
Confirm no reference instructs current builds to use the removed assembler. Preserve
historical ADRs as history.

## Scope and rollback

Keep existing package boundaries. Resolve conflicting evidence against manifests and
owning source before documenting a move. No crate renames, publication or API changes.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
