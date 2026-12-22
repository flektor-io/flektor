# RFC DEPLOY-04 · Separate execution location, persistence and isolation

**Proposed · P0 · Runtime configuration, SDKs and user guides**

## Context and problem

Flektor uses stateless for process-local execution. It still holds jobs, claims, timers
and retained results. Durable execution uses PostgreSQL and explicit migrations.
Embedded describes who manages the Host. Remote workers describe where operations run.
Process isolation and Wasm describe execution boundaries. These choices are independent
concepts but not every combination is supported.

Start with [configuration](../features/21-configuration-and-deployment.md),
[production requirements](../guides/production.md), [SDK differences](../reference/sdk-differences.md)
and [the Host-free kernel API](../../sdk/typescript/README.md). The kernel is a separate
limited interpreter surface with its own capability set.

## Starting point and prerequisites

**First task** — Trace two supported configurations end to end.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Trace one local in-memory order and one PostgreSQL execution from public creation
   options through resolved Host configuration and storage. Record defaults separately
   for Rust and TypeScript. Follow existing inventory ownership for generated output.
2. Build a matrix with Host lifecycle, backend, operation placement, isolation, supported
   targets, required features, credentials, recovery scope, result routing and evidence.
   Include remote connection to an existing Host. Distinguish tested, documented only,
   unsupported and unknown. Never infer support by multiplying independent options.
3. Write a short selection guide. Contrast disposable synchronous calls with long waits
   requiring recovery. Show what happens when another replica receives a result query.
   Explain that durable state does not guarantee exactly-once external effects.
4. Map terms to current public names and errors. Do not rename stateless APIs or add
   aliases, storage engines or unsupported combinations in this work.

## Acceptance criteria

Each supported row needs a runnable example or test path and an owner. Check invalid
combinations fail clearly. Verify a reader can choose a profile for local evaluation,
a long approval, a remote API client and a worker fleet. Check generated references
against source configuration and mark missing operational evidence explicitly.

## Scope and rollback

Correct or withdraw unsupported claims without changing runtime defaults. Publish
the matrix as a documentation decision before server and protocol work depends on it.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
