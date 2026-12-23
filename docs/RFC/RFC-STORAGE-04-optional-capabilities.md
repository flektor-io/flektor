# RFC STORAGE-04 · Enable optional durable capabilities from the SDKs

**Proposed · P2 · SDK and Host composition owners**

## Context and problem

[STORAGE-02](RFC-STORAGE-02-schema-modules.md) lets a user install the tables of a module. Installing
tables does not enable the capability. The [SDK composition](../../sdk/rust/src/host/durability.rs) does
not connect the PostgreSQL stores for promises, schedules, human tasks, entities, virtual queues, locks,
visibility, batches, retention, deployments, artifacts, or quarantine. Rust users can only connect them
through the lower-level Host package, and TypeScript users cannot connect them.

A module that creates tables with no usable feature would confuse the user.

## Starting point and prerequisites

**First task** — Trace one durable promise from an SDK option to its PostgreSQL row.

- Use the module selection and typed errors of [STORAGE-02](RFC-STORAGE-02-schema-modules.md).

This RFC does not block the first three. It can wait until after the first release.

## Proposed work

1. For each optional module, record the port, the PostgreSQL store, the background work, the required
   configuration, the authorization, and the public operations in Rust and TypeScript. Classify it:

| Class | Meaning |
| --- | --- |
| Ready | The store, the runtime path, and the public operations exist; only composition is missing |
| Incomplete | A runtime path, a background task, or a public operation is missing |
| Internal | No SDK user needs it directly |

2. Connect the Ready modules when they are selected. The selection is the only switch: it installs the
   tables, creates the adapter, and starts its background work. Do not add a second flag per capability.
3. Start with `promises` and `schedules`. The Host already has
   [promise composition](../../hosting/src/host/builder/promises.rs) and a
   [schedule dispatcher](../../hosting/src/embedded_host/schedules/dispatch.rs). The first task and the
   classification must confirm the order.
4. Require explicit settings where a safe default does not exist, such as the escrow key for awakeable
   tokens or an object store for `artifacts`. Report a missing setting while the Host is built.
5. Until a module is connected, the SDK and the CLI must say that selecting it creates tables but adds
   no SDK feature. Mark this in the [status page](../reference/status.md).
6. Treat each connected module as a separate change with its own documentation and tests.

## Acceptance criteria

- A clean Rust consumer and a clean TypeScript consumer select a module, migrate, start, use the
  capability, restart the process, and find the durable result.
- Without the module, the same operation returns the same typed capability error in both SDKs.
- Selecting a module does not weaken authorization or product scope checks.
- Background work stops when the Host stops and does not run for modules that are not selected.
- The documentation lists which modules each SDK can use.

## Scope and rollback

Do not add new durable capabilities or change the behavior of the existing stores. Leave Incomplete
modules for their own proposals. Disconnecting a module from the SDK leaves its tables and data in place.

## Verification and handoff

Run `bash ./scripts/check.sh fast <package>`, the focused Host and SDK tests with a positive test count,
and the `api`, `contracts`, and `generated` suites for public options. Follow the
[contract policy](../features/24-versioning-compatibility-and-contracts.md) and the
[repository instructions](../../AGENTS.md). Record the revision, commands, results, and open risks here.
[Series index](RFC-product-roadmap.md) · Source review `4e4b80f`.
