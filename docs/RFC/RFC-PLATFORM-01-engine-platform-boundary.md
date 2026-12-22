# RFC PLATFORM-01 · Keep the engine independently usable from a management platform

**Proposed · P0 · Product architecture, Host and Console**

## Context and problem

Flektor is usable as an embedded Rust engine, through a TypeScript bridge or via a
remote Host. Runtime coordinates execution and recovery. Host owns authenticated
transport and adapters. [The optional Console](../../apps/console/README.md) is an
internal application outside the initial release. It forwards an allow-list of Host
methods. A future management service could add organization administration, editors,
dashboards or billing. Those are possible products, not existing engine guarantees.

## Starting point and prerequisites

**First task** — Classify capabilities by operational authority.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Write a responsibility table for workflow validation, registration, execution,
   tenant authorization, worker placement, identity provisioning, deployment policy,
   usage reporting and billing. For each identify the authoritative owner, exposed
   contract, permitted caller and unavailable-dependency behavior.
2. Keep execution identity, scope enforcement, permissions, fencing, replay and
   resource limits enforced by the engine and Host even if a management UI exists.
   Keep user provisioning, commercial policy and UI state outside Core. Platforms
   must consume supported operations rather than mutate runtime tables directly.
3. Trace a local order without a management service and a managed remote start using
   scoped credentials. Identify missing public operations for SDK-14. Separate
   customer-facing requests from privileged operator actions. Preserve audit attribution.
4. Record this as a product-boundary decision before adding service processes.
   Evaluate a separate repository only via ARCH-05. No cloud dependency in embedded use.

## Acceptance criteria

Verify that local execution needs neither a platform account nor a management endpoint.
Check dependency direction with [architecture rules](../../ARCHITECTURE.md). Model an
unavailable control plane, revoked privileges, wrong tenant and duplicate start. Record
which operations can continue safely and which fail closed. Show one supported path
for a platform integration without direct storage writes.

## Scope and rollback

Deliver a decision and gap list. Defer a new service, marketplace, billing, public
Console launch and mandatory networking. Retain the existing Host authorization boundary
if a proposed integration cannot preserve it.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
