# RFC ARCH-01 · Make component ownership visible

**Implemented · P0 · Architecture and Rust package owners**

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

## Implementation record

2026-12-22, source revision `7320793df2da49c08733ac8f2baead1f20b6c693`: the six package
identities, source paths, and direct owner dependencies were compared with
`cargo metadata --no-deps --format-version 1`. The architecture map now includes the four owner
lookup tasks, their test entry points, library checks, and an execution path through the injected
store port. The SDK, glossary, support, and telemetry owner descriptions were corrected where they
still described the removed assembler. No package boundary or API changed. Revert these
documentation changes to roll back this decision.

The documentation lane passed outside the sandbox: 11 Rust snippets compiled, one was ignored with
a reason, and the SDK and Plugin SDK ran three and two doctests respectively. The English-language
check and the local-link checker also passed. The first sandboxed attempt failed because Windows
could not start `protoc`; `protoc --version` succeeded outside the sandbox. A stable check outside
the sandbox passed the architecture, observability, configuration, port, layer, and contract
ownership gates, including 21 configuration tests. It stopped at the license check: the root
`LICENSE` has CRLF bytes in this checkout while the SDK copy and the indexed root file have LF.
The stable check remains blocked on a consistent checkout and must be repeated. Concurrent earlier
validation runs shared a timing report, so their summary durations are not attributable to an
individual run.

The generated hidden bridge inventory retains historical assembler wording for retired entries and
must only be changed through its generator. Registry availability is tracked by the release checklist.

### Completion, 2026-12-23

Base revision `d93636b`. The static half of the stable suite (`FLEKTOR_STABLE_PART=static`) passed
its 25 steps in a Linux container, including the license, architecture, layer, configuration
inventory, Clippy, and documentation gates. The tests of the stable suite were not part of that run.

- Root and package licenses are now checked out with LF, which removes the license blockage above.
- The telemetry guide, feature 22, and the telemetry README name the real owner of the exporter:
  the private `flektor-infrastructure-telemetry` package, composed by the service build. SDK
  embedders inject an observability port.
- The nightly telemetry workflow selected an SDK test that no longer exists. It now runs
  `otlp_collector` in the telemetry package. That test passed against the pinned Collector image on
  Windows (1 test). It cannot run inside a container that uses Docker Desktop, because the Collector
  port is published only on the loopback address of the host.
- The six package identities were compared with `cargo metadata` again and match.

Decision: adopted. Remaining evidence: the first nightly run of the workflow.
