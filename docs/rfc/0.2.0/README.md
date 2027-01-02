# Implementing Flektor 0.2.0

Start with the [integrated evidence](../evidence-0.2.0.md) and [ordered plan](../implementation-0.2.0.md).
These appendices are part of RFCs 0012 through 0030. They describe the baseline at
`3d247510ee7d2e2a9acd40f71f838963795f7eac` and proposed behavior for the next release.
No API proposal or test expectation is a claim about a shipping binary.

## Pick a change

Read the [binding decisions](decisions.md), [Host API](contracts/host-api.md) and
[acceptance protocol](test-matrices/acceptance.md). The designs are fixed for implementation.
Availability remains unverified until the owning change passes its gates.


1. Select a [work order](pull-requests/README.md). Read its entire parent RFC, the contracts
   linked under Decision and constraints, and the indicated source and tests. Verify predecessor
   commits on the integration branch. Keep unrelated fixes in their own orders.
2. Reconcile the snapshot with current code by stable ID. Treat exact versioned contracts and
   owning source as authoritative for existing behavior. Preserve observed fixtures even when an
   issue has been fixed. Capture new discrepancies in the review record before changing a contract.
3. Demonstrate the failing case or missing guarantee first. Write the smallest change at the owner.
   Update the consumer and generated artifacts through their generator. Follow
   [feature 24](../../../docs/features/24-versioning-compatibility-and-contracts.md) for every
   public change. Keep defaults, wire formats and historical readers. A newly required field,
   widened closed public union or changed error code needs compatibility review before landing.
4. Apply the [matrix and review record](test-matrices/cross-layer.md), including the parent
   acceptance and rollback steps. Update the affected feature guide, its index, connector fiche
   and package examples as applicable. Keep unverified routes marked pending. Never promote an
   optional capability to required by counting its descriptor.

## Maps and decisions

| Question | Reference |
| --- | --- |
| What is promised and what can consumers import? | [68 commitments](inventories/sdk-capabilities.md), [166 planned session entries (145 at main)](inventories/session-surface.md) |
| Which action, grant and retry key apply? | [35 administrative actions](inventories/admin-operations.md), [28 control methods](inventories/control-wire.md) |
| What executes where? | [48 operations](inventories/operations.md), [211 expressions](inventories/kernel-expressions.md) |
| Which integrations need live evidence? | [15 connectors](inventories/connectors.md), [6 original infrastructure packages](inventories/infrastructure.md), [57 ports](inventories/ports.md) |
| What should each SDK expose? | [Rust](contracts/rust-api.md), [TypeScript](contracts/typescript-api.md), [Rust example](examples/rust/README.md), [TS example](examples/typescript/README.md) |
| How do I choose and activate storage? | [Composition](contracts/adapter-composition.md), [PostgreSQL](contracts/postgres.md) |
| What happens under partial failure? | [Execution guarantees](contracts/execution-guarantees.md), [error model](contracts/error-model.md), [361 registry entries](contracts/error-registry.md) |
| What was actually observed? | [Investigations and remaining experiments](investigations/README.md) |

The [registry design](../0030-connectors-from-package-registries.md) owns the new connector
distribution route. See the [target matrix](inventories/registry-targets.md), the
[original proposal review](investigations/registry-140.md) and the
[custom persistence requirements](contracts/durability.md).

## Shared design rules

Keep canonical workflows, domain invariants and stable error metadata in their existing owners.
Core accepts neutral descriptors. Providers own I/O. Host owns installation, authorization and
recovery. SDKs own ergonomic construction and diagnostics. TS remote clients cannot install
server-side authorities. Never introduce a second persistence path to make a client example work.

For non-SDK orders, preserve the current public signatures unless a linked contract explicitly
adds a method. For a pure test change, compare before and after evidence instead of adding an API.
All examples marked proposed are implementation targets. Run them against built packages in the
owning PR. No review may depend on an earlier chat, generated HTML or a developer's local database.
