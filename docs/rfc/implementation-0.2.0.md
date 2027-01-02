# Implementation plan for Flektor 0.2.0

**Implementation specification · 19 RFCs · 64 proposed pull requests · Rust and TypeScript**

Start from `main` at
`3d247510ee7d2e2a9acd40f71f838963795f7eac`. The integration branch for this plan is
`feat/release-0.2.0`. All changes described here target **0.2.0**. This plan does not bump
versions, authorize publication or change the [versioning policy](../reference/versioning-policy.md).
This is a minor release. PR 12A records the 0.1.x compatibility baseline and publication scope.
No patch exception applies. Preserve existing clients and the signed bundle route.

Read the [integrated evidence](evidence-0.2.0.md) before interpreting older RFCs. It supersedes
branch-by-branch findings where the code differs. The older proposals remain historical context.
Long-running load tests, soak tests and capacity campaigns are excluded. Bounded fault tests,
resource measurements and recovery checks remain in scope.

## Working documents

Apply the [binding decisions](0.2.0/decisions.md). Start with 12A and 12B. Use the
[acceptance cases](0.2.0/test-matrices/acceptance.md) for each work order. The case ID matches
the PR ID, independent of table position. Archive a separate observation per required runner.


Read the [implementation guide](0.2.0/README.md) and the [individual work orders](0.2.0/pull-requests/README.md).
The original 50 IDs are preserved. 22B/G and 22C/H verify existing archive and batch behavior. Separate integration from activation
for 22D/I, 22E/J and 22F/K. Keep new capabilities disabled
until the second half passes. 23A precedes 22I because rollout needs the typed admin routes.
Build 23A against the existing transport independently of module activation. In 12B install the
evidence format first. Populate the final inventories as each owner lands.

## How to execute one PR

1. Select a row whose predecessors have landed. IDs are local to this plan, not GitHub numbers.
   Follow its linked RFC from the beginning, including ownership, failure cases and rollback.
   Compare the current integration SHA with the evidence baseline. If the behavior is already
   fixed, retain the regression and record why no product change was needed.
2. Read [AGENTS.md](../../AGENTS.md), [architecture](../../ARCHITECTURE.md),
   [feature 24](../features/24-versioning-compatibility-and-contracts.md) and the affected package
   README. Follow [contribution rules](../../CONTRIBUTING.md) in a clean worktree. Verify the
   starting commit contains all predecessor PRs. Keep unrelated changes and release files out.
3. Reproduce the failure or missing capability first. Write the observable contract as a fixture.
   Start with the owning domain or port, then the Host, transport, Rust facade and TS facade.
   Keep Core independent of providers. Run consumers through public packages. Use fixture doubles
   for deterministic failures and a real service for each service guarantee.
4. Follow the binding decisions and named signatures. Reuse existing routes where specified.
   An example with helper variables needs a full runnable fixture in the PR that implements it.
   Update the [feature index](../features/README.md), relevant module or connector guide and
   [RFC index](README.md) with tested availability. Never edit generated outputs by hand.
5. Attach the evidence record below to the PR. Report failing commands with the smallest
   reproducer, distinguish missing dependencies from product errors, and leave CI pending until
   it runs on that SHA. Do not combine release preparation with unrelated implementation.

## Registry integration

[0030](0030-connectors-from-package-registries.md) integrates PR 140 under a unique ID.
30A starts after 12B. 30B and 30C can progress independently. 30D defines verification before
the manager consumes registry data. 30E–I complete admission, distribution and rollback.
Use local candidate registries and synthetic test signers. The owner supplies real publication
receipts at release time. Never require production publication as a prerequisite for a PR.

## Scheduling

- **Foundation** — 12A and 12B define what the candidate must preserve. Initially record known
  gaps as explicit outstanding rows. A new regression always fails. Remove each outstanding row
  with its owning fix. No outstanding mandatory row may survive 29B.
- **First fixes** — After 12B prioritize independent cancellation, raw control, artifact integrity,
  Host configuration and the kernel boundary. Start migration work as soon as 15C lands.
- **Integration** — Resolve custom port semantics before certifying providers. Negotiate changes
  to contract sources in one owner at a time. Serialize edits to session exports, generated
  inventories, common Cargo manifests and capability baselines. Rebase dependent changes and
  regenerate from the combined owners rather than accepting a stale side of a conflict.
- **Verification** — Run state races, modules, provider cases, admin and SDK journeys when their
  row dependencies are satisfied. Prepare platform runners early. Run the final artifact and
  rollback rehearsals after the last required change and invalidate results on any rebuild.

## PR dependency graph

| PR | After | Specification | First deliverable |
| --- | --- | --- | --- |
| 12A | start | [Release compatibility and evidence](0012-compatibility.md#pr-12a) | Freeze compatibility inputs and the minor release scope |
| 12B | 12A | [Release compatibility and evidence](0012-compatibility.md#pr-12b) | Derive the evidence report from manifests, session inventory and executable cases |
| 13A | 12B | [Typed Host composition and preflight](0013-host-composition.md#pr-13a) | Add Rust constructors, canonical validation and a standalone crate test with only public SDK imports |
| 13B | 13A | [Typed Host composition and preflight](0013-host-composition.md#pr-13b) | Generate strict TS options, validate dynamic inputs and compare diagnostics with Rust on the same invalid and valid documents |
| 13C | 13B | [Typed Host composition and preflight](0013-host-composition.md#pr-13c) | Add a preflight API in both facades and failure injection at each acquisition |
| 14A | 12B | [Session cancellation, deadlines and results](0014-session-lifecycle.md#pr-14a) | Add the per-waiter `definitionLoadTimeoutMs`; prove independent deadlines, the shared ceiling and stale-generation isolation with fake timers and an attachment barrier |
| 14B | 14A | [Session cancellation, deadlines and results](0014-session-lifecycle.md#pr-14b) | Align handle diagnostics, close and result consumption examples in Rust and TS |
| 15A | 12B | [Execution identity and recoverable commands](0015-control-recovery.md#pr-15a) | Fix the raw Rust path |
| 15B | 15A | [Execution identity and recoverable commands](0015-control-recovery.md#pr-15b) | Expose caller-owned command identity in TS and typed recovery helpers in both SDKs |
| 15C | 15B | [Execution identity and recoverable commands](0015-control-recovery.md#pr-15c) | Generalize the response-loss fixture for SubmitControl in Rust and TS |
| 16A | 12B | [Public artifact access and exact reads](0016-artifact-integrity.md#pr-16a) | Expose the TS family and add Rust and TS package consumers covering absent storage, valid data, scoped access and close |
| 16B | 16A | [Public artifact access and exact reads](0016-artifact-integrity.md#pr-16b) | Implement exact assembly in both clients |
| 16C | 16B | [Public artifact access and exact reads](0016-artifact-integrity.md#pr-16c) | Exercise multipart cancellation, streaming backpressure, manifests, retention pins and restart against a disposable S3-compatible service and PostgreSQL |
| 17A | 12B | [Kernel documents, expressions and callback types](0017-kernel-parity.md#pr-17a) | Implement the document conversion and shared paired fixtures including ambiguous aliases, payload keys, invalid schemas and wrong function arity |
| 17B | 17A | [Kernel documents, expressions and callback types](0017-kernel-parity.md#pr-17b) | Enforce lexical scope and callback shape in the owning profile and SDK helpers |
| 17C | 17B | [Kernel documents, expressions and callback types](0017-kernel-parity.md#pr-17c) | Cover manual and automatic stepping, logical time, deterministic ordering, duplicate and late completion, cancellation, bounded recursion and disposal in installed Wasm and native Rust |
| 18A | 13C | [Remote port streams, fallback and shutdown](0018-remote-adapters.md#pr-18a) | Add a real loopback fixture with request counters, slow reader, first-frame error, partial reply and cancellation |
| 18B | 18A | [Remote port streams, fallback and shutdown](0018-remote-adapters.md#pr-18b) | Implement the three failure policies, safe fallback and named-port validation |
| 18C | 18B | [Remote port streams, fallback and shutdown](0018-remote-adapters.md#pr-18c) | Implement resource ownership and awaited teardown for shared instances, partial startup and repeated close |
| 19A | 18C | [Custom persistence, queues and external effects](0019-durable-adapters.md#pr-19a) | Publish provider-neutral fixtures and minimal Rust and TS consumer examples |
| 19B | 19A | [Custom persistence, queues and external effects](0019-durable-adapters.md#pr-19b) | Gate durable startup, implement the atomic or outbox path, and test a cut after each write, before enqueue, after destination success and before ACK |
| 19C | 19B | [Custom persistence, queues and external effects](0019-durable-adapters.md#pr-19c) | Exercise two Hosts, ownership transfer, broker rebalance and destination deduplication |
| 20A | 15C | [Persisted upgrades, migration receipts and rollback](0020-replay-migrations.md#pr-20a) | Repair the scoped fixture, seed setup, live variables and executable commands |
| 20B | 20A | [Persisted upgrades, migration receipts and rollback](0020-replay-migrations.md#pr-20b) | Run Connect response loss in Rust and TypeScript and gRPC loss in the CLI |
| 20C | 20B | [Persisted upgrades, migration receipts and rollback](0020-replay-migrations.md#pr-20c) | Generate version-pinned replay fixtures and rehearse upgrade and rollback |
| 21A | 19C,20C | [Human decisions, timers and concurrent ownership](0021-state-races.md#pr-21a) | Add deterministic interleavings, a bounded model of claim ownership and two-connection service cases |
| 21B | 21A | [Human decisions, timers and concurrent ownership](0021-state-races.md#pr-21b) | Repair any failing conditional transitions in their owners |
| 22A | 13C,19C,20C | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22a) | Implement readiness reporting and visibility parity |
| 22B | 22A | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22b) | Verify existing archive.rs and retention with explicit policy, legal holds, pins and verified S3 archive restore before pruning |
| 22G | 22B | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22g) | Verify existing retention and restore in Rust and TypeScript |
| 22C | 22G | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22c) | Verify existing batch_recovery.rs preview and apply |
| 22H | 22C | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22h) | Verify existing batch recovery in Rust and TypeScript |
| 22D | 22H | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22d) | Connect deployment_registry.rs for placement, builds, rollout and stable pins |
| 23A | 15C | [Control surface and administrative parity](0023-admin-parity.md#pr-23a) | Add tag history in both clients and complete TS rollout and repin |
| 22I | 22D,23A | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22i) | Expose and verify deployment management in Rust and TypeScript |
| 22E | 22I | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22e) | Connect vqueue.rs quotas, reschedule and dequeue |
| 22J | 22E | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22j) | Expose and verify virtual queue in Rust and TypeScript |
| 22F | 22J | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22f) | Connect entities.rs registration, inbox and outbox |
| 22K | 22F | [PostgreSQL readiness and remaining modules](0022-storage-modules.md#pr-22k) | Expose and verify entity command in Rust and TypeScript |
| 23B | 23A | [Control surface and administrative parity](0023-admin-parity.md#pr-23b) | Walk every administrative row with a scoped caller and a denied caller |
| 24A | 13C,18C | [Provider availability and real service contracts](0024-provider-profiles.md#pr-24a) | Generate and check the feature-to-target table, improve the TS diagnostic and run a Rust Kafka Host with a remote TS registration and correlated event |
| 24B | 24A | [Provider availability and real service contracts](0024-provider-profiles.md#pr-24b) | Build the optional managed profile separately |
| 24C | 24B | [Provider availability and real service contracts](0024-provider-profiles.md#pr-24c) | Exercise real Redis, Vault, OIDC, HTTP ingress and audit with both consumers |
| 25A | 19C,24C | [Connector and extension conformance](0025-connector-promotion.md#pr-25a) | Compile the ledger and both public connector examples |
| 25B | 25A | [Connector and extension conformance](0025-connector-promotion.md#pr-25b) | Exercise SQL query, execute and transactional batch, S3 multipart and truncation, messaging publish and ACK, CDC cursor recovery and DataFrame nulls and memory limits |
| 25C | 25B | [Connector and extension conformance](0025-connector-promotion.md#pr-25c) | Exercise Python and shell process cleanup, Docker cancellation, Kubernetes job termination and SSH and SFTP interrupted transfer in disposable fixtures |
| 25D | 25C | [Connector and extension conformance](0025-connector-promotion.md#pr-25d) | Run a packaged plugin and Code worker with mismatched pins, reconnect, BlobRef limits and credit exhaustion |
| 26A | 13C,15C,18C | [Error contracts, scope and observability](0026-diagnostics.md#pr-26a) | Create shared invalid-input and unknown-code fixtures |
| 26B | 26A | [Error contracts, scope and observability](0026-diagnostics.md#pr-26b) | Test scope grants, denied side effects, explicit capture, debug level, truncation and redaction across transports and a disposable collector |
| 27A | 13C,14B,15C,16C,17C,23B,26B | [Typed workflow journeys and public imports](0027-developer-experience.md#pr-27a) | Implement additive typed wrappers and codec diagnostics |
| 27B | 27A | [Typed workflow journeys and public imports](0027-developer-experience.md#pr-27b) | Ship mirrored examples and an imports-by-task guide |
| 28A | 14B,17C,19C,25D,26B | [Bounded performance and resource regressions](0028-bounded-performance.md#pr-28a) | Add finite fixtures for Rust allocation and replay and Node and Bun lifecycle costs |
| 28B | 28A | [Bounded performance and resource regressions](0028-bounded-performance.md#pr-28b) | Run paired reference and candidate measurements |
| 30A | 12B | [Connector registries](0030-connectors-from-package-registries.md#pr-30a) | Freeze package identities and target mapping |
| 30B | 30A,25A | [Connector registries](0030-connectors-from-package-registries.md#pr-30b) | Expose neutral provider factories and opt-in sidecars for all 15 connectors |
| 30C | 30A,24A | [Connector registries](0030-connectors-from-package-registries.md#pr-30c) | Build metadata wrappers, platform packages, SBOMs and size reports |
| 30D | 30B,30C,18C | [Connector registries](0030-connectors-from-package-registries.md#pr-30d) | Verify the owner manifest and registry provenance before issuing any receipt |
| 30E | 30D | [Connector registries](0030-connectors-from-package-registries.md#pr-30e) | Add lock v2, explicit migration and atomic offline preparation |
| 30F | 30E,13C,26A | [Connector registries](0030-connectors-from-package-registries.md#pr-30f) | Resolve all first-party names from the consuming project in Node and Bun |
| 30G | 30E,24C | [Connector registries](0030-connectors-from-package-registries.md#pr-30g) | Integrate CLI and server preparation with scoped sidecar secret mediation |
| 30H | 30F,30G,25D,27B | [Connector registries](0030-connectors-from-package-registries.md#pr-30h) | Run cross-language provider and sidecar conformance for every supported target |
| 30I | 30H | [Connector registries](0030-connectors-from-package-registries.md#pr-30i) | Rehearse dual-channel release, receipt resumption and downgrade |
| 29A | 21B,22K,24C,25D,26B,27B,28B,30I | [Installed artifacts and final compatibility rehearsal](0029-installed-release.md#pr-29a) | Create an isolated package rehearsal per target and capture tarball and crate checksums |
| 29B | 29A | [Installed artifacts and final compatibility rehearsal](0029-installed-release.md#pr-29b) | Freeze a candidate after all dependency PRs |

## Test setup

Use the pinned toolchain, Python with tomllib, Bun and Node versions from the repository,
and [script prerequisites](../../scripts/README.md). Start commands at the repository root in a
fresh shell. Each RFC lists an entry check, not complete coverage. Install the TS workspace with
its frozen lockfile. Build native and Wasm artifacts from the same SHA before integration tests.
Use the workspace authoring script when a case requires real Wasm. Run type checks independently
of Bun's runtime tests. A stale dist directory cannot certify a public API.

For service cases use disposable databases, per-run schemas and TLS fixtures. Set
`FLEKTOR_TEST_SERVICES=1` for gated Rust tests. Check for early SKIP messages even on exit zero.
For TS use `FLEKTOR_SERVICE_E2E=1` with the Redis TLS fixture and
`FLEKTOR_RUN_DURABLE_TYPESCRIPT_CONFORMANCE=1` with a disposable database and escrow key.
The [migration setup](../../scripts/conformance/migrations/README.md) needs the changes in 20A.
Use the client feature, a loopback proxy endpoint, an ephemeral token and the variables
`FLEKTOR_MIGRATION_LIVE_ORGANIZATION`, `FLEKTOR_MIGRATION_LIVE_PROJECT` and
`FLEKTOR_MIGRATION_LIVE_ENVIRONMENT`. Never commit credentials, raw request bodies or database dumps.

## Completion criteria

- Run the focused regression, the owning package checks and reverse dependents. Use
  `./scripts/check.sh fast <package>` during iteration and
  `./scripts/check.sh affected --docs <package>...` for scoped validation.
  Run `./scripts/check.sh docs` after Markdown edits and `./scripts/check.sh` before completion.
  For relevant changes also run the api, contracts, generated, dependencies and msrv suites.
  Include a clean consumer build for public changes. Record actual test counts and early returns.
- Require success, malformed input, unavailable capability, interruption and recovery for every
  changed journey. Include managed stateless, managed durable and remote when applicable.
  Explicitly test denied combinations. A kernel-only case must require no Host.
- Compare the persisted and public contract against 0.1.3. Preserve scoped redaction, deadline
  propagation, idempotent retries, deterministic replay and fenced writes. Review every baseline
  change separately. Restore old readers on a copy before declaring rollback possible.
- Record the implementation SHA and tree digest, changed paths and owners from plan, fixture
  versions, commands, outcomes, counts, unresolved limitations and exact-SHA CI links. Use a
  machine-readable record per scenario. The following is a template, not a test result.

```json
{
  "pr": "15C", "scenario": "lost-control-response", "language": "rust",
  "profile": "service", "provider": "postgres", "sha": null, "treeDigest": null,
  "executed": 0, "skipped": 0, "status": "pending",
  "expected": ["APPLIED", "DUPLICATE", "EXECUTION_CONFLICT"]
}
```

## Release decision

29B verifies that every row has landed and every capability claim maps to a passing check on the
same candidate. Block on a silent partial read, lost durable intent, duplicate transition, cross-scope
disclosure, an incompatible public surface, a missing promised provider or a failing default install.
Stop intake and drain workers before reverting. Preserve pending commands and effects. Use the
tested restore procedure in [RFC 0020](0020-replay-migrations.md) if data has advanced past the
previous reader. The owner decides whether to merge, tag or publish.
