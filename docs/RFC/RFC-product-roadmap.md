# Flektor architecture, product and contributor roadmap

**25 proposed RFCs · Source review `e86304031ccb504ae61bbc5ee44a6f81081b4dbf`**

These proposals cover library use, infrastructure, extensions, maintenance and learning.
They describe future decisions and experiments. Existing source, published contracts and
verified release records determine what works today. Each linked RFC carries its own
problem statement, source evidence, first task, inputs, scope, tests and rollback.
The [performance series](RFC-PERF-second-round.md) tracks CPU, memory and storage
experiments separately.
The [open source and release roadmap](RFC-release-roadmap.md) coordinates 35 tasks
for the public launch with zero additional spending. It covers Bun as the primary
TypeScript runtime, independent Node.js support, Rust availability and enterprise
installations with restricted or disconnected networks.

## Start here

For one session, start with **RELEASE-01** to resolve conflicting installation and
publication guidance. Next choose **DEPLOY-04** for runtime profiles or **ARCH-01** for
source ownership. These are useful standalone outcomes. Do not perform all later changes
as one implementation batch.

For concurrent sessions, claim a narrow deliverable and check the current worktree and
active changes before editing. A wave indicates the earliest dependency depth. It does
not require completion of unrelated work in earlier waves. Priority describes the value
of resolving a decision, independent of its implementation cost.

- **P0** establishes an authoritative baseline or resolves an immediate ambiguity.
- **P1** improves a primary consumer or contributor path once the required decisions exist.
- **P2** expands delivery, reorganizes code or exercises a tested integration.
- **P3** expands the supported ecosystem after its operating model has been proven.

An input counts as available when its stated deliverable is verified at the working
revision. An equivalent existing decision can satisfy it. A proposal file alone cannot.
Discovery, mapping and reversible experiments can proceed before an input is settled.
If a prerequisite is rejected, revisit the dependent assumption before proceeding.

## Priority and dependency index

| Wave | Priority | RFC | Direct inputs | First task |
| ---: | --- | --- | --- | --- |
| 0 | P0 | [ARCH-01 · Make component ownership visible](RFC-ARCH-01-ownership-map.md) | None | Trace one order from SDK to storage |
| 0 | P0 | [DEPLOY-04 · Separate execution location, persistence and isolation](RFC-DEPLOY-04-execution-matrix.md) | None | Trace two supported configurations end to end |
| 0 | P0 | [DX-01 · Give contributors fast, honest validation feedback](RFC-DX-01-validation-loops.md) | None | Measure documentation checks separately |
| 0 | P0 | [DX-03 · Isolate concurrent development and benchmark evidence](RFC-DX-03-concurrent-worktrees.md) | None | Audit shared target and temporary paths |
| 0 | P0 | [PLATFORM-01 · Keep the engine independently usable from a management platform](RFC-PLATFORM-01-engine-platform-boundary.md) | None | Classify capabilities by operational authority |
| 0 | P0 | [PLUGIN-03 · Choose a local operation, worker or installed plugin](RFC-PLUGIN-03-extension-levels.md) | None | Implement one example specification across three execution models |
| 0 | P0 | [RELEASE-01 · Distinguish product versions, compatibility and availability](RFC-RELEASE-01-version-availability.md) | None | Reconcile the initial release claims |
| 1 | P2 | [ARCH-02 · Align source paths with component ownership](RFC-ARCH-02-source-layout.md) | ARCH-01 | Inventory path consumers before moving anything |
| 1 | P1 | [ARCH-03 · Split large owners by behavior](RFC-ARCH-03-module-cohesion.md) | ARCH-01 | Extract one PostgreSQL responsibility |
| 1 | P1 | [ARCH-04 · Retire unnecessary internal bridges and dependencies](RFC-ARCH-04-internal-boundaries.md) | ARCH-01 | Classify one hidden bridge and its consumers |
| 1 | P2 | [ARCH-05 · Define when a component merits a separate repository](RFC-ARCH-05-repository-boundaries.md) | ARCH-01, PLATFORM-01 | Assess one connector as a paper exercise |
| 1 | P1 | [DEPLOY-01 · Define an independently deployable Flektor server](RFC-DEPLOY-01-server-product.md) | PLATFORM-01, DEPLOY-04 | Compare existing server entry points |
| 1 | P1 | [DOCS-01 · Organize documentation around reader tasks](RFC-DOCS-01-reader-paths.md) | ARCH-01, DEPLOY-04 | Test four journeys from the root README |
| 1 | P1 | [DOCS-03 · Verify live references, versions and accessibility](RFC-DOCS-03-documentation-quality.md) | RELEASE-01 | Reproduce stale inline references in a small fixture |
| 1 | P1 | [DX-02 · Make maintainability checks reflect actual risks](RFC-DX-02-maintainability-checks.md) | ARCH-01, DX-01 | Classify existing gates using real changes |
| 1 | P2 | [PLUGIN-01 · Give plugin authors a reproducible local workflow](RFC-PLUGIN-01-author-workflow.md) | PLUGIN-03 | Build the minimal connector outside the repository |
| 1 | P1 | [RELEASE-02 · Unify release preparation, verification and recovery](RFC-RELEASE-02-release-orchestration.md) | RELEASE-01 | Map the manual and automated release stages |
| 1 | P1 | [SDK-13 · Simplify installation and SDK profile selection](RFC-SDK-13-consumer-profiles.md) | RELEASE-01 | Compile two minimal consumers outside the workspace |
| 1 | P1 | [SDK-14 · Specify a public cross-language workflow API](RFC-SDK-14-public-control-api.md) | PLATFORM-01, DEPLOY-04, RELEASE-01 | Classify the lifecycle operations against current protocols |
| 2 | P2 | [DEPLOY-02 · Package reproducible server images and Compose examples](RFC-DEPLOY-02-oci-distribution.md) | DEPLOY-01, RELEASE-01 | Stage a local image from verified server artifacts |
| 2 | P2 | [DEPLOY-05 · Prove recovery and rolling upgrade boundaries](RFC-DEPLOY-05-recovery-upgrades.md) | DEPLOY-01 | Define failure oracles for a two-Host test |
| 2 | P2 | [DOCS-02 · Make the first workflow reproducible in both SDKs](RFC-DOCS-02-first-workflow.md) | SDK-13 | Run the shared order from a clean directory |
| 2 | P3 | [PLUGIN-02 · Release connector packages independently of the engine](RFC-PLUGIN-02-independent-releases.md) | RELEASE-02, PLUGIN-03 | Dry-run a single-provider update against a local registry |
| 2 | P3 | [SDK-15 · Stage independent clients and remote workers](RFC-SDK-15-remote-clients-workers.md) | SDK-14 | Build an independent client conformance fixture |
| 3 | P3 | [DEPLOY-03 · Provide Kubernetes reference deployments and scaling guidance](RFC-DEPLOY-03-kubernetes.md) | DEPLOY-02, DEPLOY-05 | Validate one replica and a controlled drain |

## PostgreSQL schema series

These four proposals reduce the tables that a Flektor user must create, from 83 to 29 by default. They
are separate from the 25 proposals above. Complete the first three before the first public release,
because they change the installed schema and public types.

| Order | Priority | RFC | Direct inputs | First task |
| ---: | --- | --- | --- | --- |
| 1 | P1 | [STORAGE-01 · Remove and merge redundant PostgreSQL tables](RFC-STORAGE-01-table-consolidation.md) | None | Compare the read and write paths of the seven receipt tables |
| 2 | P1 | [STORAGE-02 · Install only the PostgreSQL modules that a Host needs](RFC-STORAGE-02-schema-modules.md) | STORAGE-01 | Run one durable workflow with only the tables of the minimal base |
| 3 | P1 | [STORAGE-03 · Start the first release from a clean PostgreSQL baseline](RFC-STORAGE-03-clean-baseline.md) | STORAGE-01, STORAGE-02 | Compare the catalogs of two databases built from the current chain |
| 4 | P2 | [STORAGE-04 · Enable optional durable capabilities from the SDKs](RFC-STORAGE-04-optional-capabilities.md) | STORAGE-02 | Trace one durable promise from an SDK option to its PostgreSQL row |

All four are implemented; STORAGE-02 and STORAGE-03 shipped together. STORAGE-04 connects `promises` and
`schedules`. Its record lists what each other module still needs.

## Final measurement

[PERF-28 · Measure the maximum throughput of every execution mode](RFC-PERF-28-maximum-throughput-baseline.md)
runs last, after every RFC that changes shipped runtime code is closed or excluded in writing. It is a
baseline: it changes no product code and does not block the public launch.

## Independent starting assignments

| Session | Initial result | Files to coordinate |
| --- | --- | --- |
| Release | RELEASE-01 evidence table for each product and target | Release guides and inventory inputs |
| Engine | ARCH-01 map of six Rust owners and one execution trace | Architecture and SDK overview |
| Runtime | DEPLOY-04 table of supported modes and recovery semantics | Feature configuration and production guide |
| Extensions | PLUGIN-03 selection guide and shared example specification | Plugin guide and connector examples |
| Product | PLATFORM-01 decision on authority and offline operation | Product decision record and Console references |
| Tooling | DX-01 timing baseline and DX-03 output-path audit | Check runner, planner and contributor guide |

## Coordination rules

- ARCH-02 should follow the ownership decision and avoid moving files under active
  ARCH-03, PERF-17, PERF-20 or PERF-24 edits. Finish behavior changes separately from
  path moves. Coordinate changes to generated path inventories with DOCS-03.
- SDK-13 owns package profile evidence. DOCS-02 owns the displayed tutorial commands.
  DOCS-01 owns navigation. Publish one copy of each example and link it from the others.
- DEPLOY-01 can establish the process lifecycle before SDK-14 settles public endpoints.
  Keep the private control surface private. Coordinate public examples with SDK-14.
- DEPLOY-02 and DEPLOY-05 can progress independently after the server profile exists.
  DEPLOY-03 requires both packaging evidence and a tested failure procedure before a
  distributed example can be presented as supported.
- PLUGIN-01 can use local artifacts. PLUGIN-02 requires a release procedure before
  independent promotion. Do not combine local scaffolding with real registry writes.
- DX-01 and DX-03 can gather evidence together. Give changes to the shared check runner
  a single owner. Never infer clean benchmark isolation from separate worktrees alone.

## How to close an RFC

1. Read [AGENTS.md](../../AGENTS.md), inspect status and diffs and check the owning
   sources. Review [architecture](../../ARCHITECTURE.md) and
   [compatibility policy](../features/24-versioning-compatibility-and-contracts.md)
   when relevant. Follow [component validation](../development/component-loops.md).
2. Record the smallest deliverable and what remains excluded. For a design RFC a
   reviewed decision record may be sufficient. For a new supported feature, require
   executable evidence. Do not infer adoption from documentation or a passing build.
3. Work in one owner at a time. Use the repository's source-to-output workflow for
   generated documents. Check focused tests, full applicable validation and the final
   diff. Never change unrelated baselines to obtain a passing result.
4. Append an implementation record with decision, date, exact SHA and tree digest,
   affected paths, before/after evidence, commands and test counts, compatibility,
   rollback and outstanding work. Mark each result adopted, partial, rejected or pending.
   Update dependencies only when the required outcome changes.

No RFC authorizes external publication, provisioning a live cluster, changing trust
roots, migrating real data or changing the supported compatibility promise by itself.
