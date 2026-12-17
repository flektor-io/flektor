# Workflow evolution and upgrade review

Reviewed against `25c65d03` on 2026-11-16 as a source and documentation review. Priorities are
reviewer estimates of product impact, not measured incident rates.

## Scope and method

This review asks what happens to executions that are running, waiting on an event, sleeping on a
timer, or blocked on a human task when (a) a new version of the same workflow is registered and
(b) a new engine or SDK release (1.0 → 1.x) is deployed over the same durable store.

- **Read:** the workflow registry, execution pins, pin validation, the Graph migration planner and
  its Host apply path, the durable control migration registry, schedule creation and dispatch,
  batch recovery actions, protocol resume policy, features 07, 09, 16, 24, and 31, the versioning
  policy, and the worker rollout guide.
- **Executed:** nothing. No Host was upgraded over a live PostgreSQL store, and no test was run.
- **Web research:** none. Competitor versioning models are compared in
  [competitive capability gaps](competitive-capability-gaps.md).

Durability of individual commits is covered by the
[failure correctness and durability review](failure-correctness-and-durability.md), and the
migration-receipt runbook gap by [operability and diagnosability](operability-and-diagnosability.md)
(OP-01). They are not repeated here.

## Short answers

| Question | Answer | Evidence |
| --- | --- | --- |
| How is a workflow version identified and fixed? | `(scope, workflow_id, version)` with a canonical artifact digest. Re-registering the same identity with another digest is a `RegistrationConflict`. A start resolves an exact version, a tag, or `latest` once and stores the binding in `ExecutionPins.definition`. | `WorkflowRegistryState::register`, `ExecutionPins`, feature 16 "Workflow version lifecycle" |
| What does replay see if the document changed? | The execution's own copy. `ExecutionView.definition` embeds the document, and `validate_execution_pins` recomputes its canonical digest against the pinned binding before every delivery. The registry is not consulted again for a running Graph execution. | `Engine::validate_execution_pins` |
| Is there a supported way to migrate, correct, bulk-cancel, or drain old executions? | Per-execution Graph migration (`PlanMigration`/`ApplyMigration`) with a declarative map; per-execution cancel, terminate, reset, and restart-as-new; version disable for new starts. There is no bulk migration and no bulk cancel. Code workflows cannot be migrated. | `MigrationPlan::build_until`, `BatchRecoveryAction` |
| What does feature 24 guarantee for persisted state across engine versions? | A required `schema_version`, no dual-read, and "a major version and a tested migration strategy" for a format change. It does not state that a 1.x Host resumes executions started by 1.0. | feature 24, versioning policy |
| What happens to pinned runtime profiles? | The profile binding (selector, effective reference, config fingerprint) is copied into the execution pins and carried forward unchanged by pin validation. Profile changes affect new starts only. | `RuntimeProfileBinding`, `validate_execution_pins` |
| What happens to schedules that point at a version? | A schedule stores one exact `workflow_version` string and starts that version for every occurrence. It does not follow a tag or `latest`. | `CreateScheduleRequest`, `start_and_settle_schedule_occurrence` |

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| EVO-01 | P0 | The native operator pin digest covers presentation fields, so an engine release that edits any native operator descriptor pauses every live execution using it. | Decision needed before 1.0 |
| EVO-02 | P1 | Migration apply keeps the source operator and package pins; a target that uses a different operator set is expected to pause on its next delivery. | No |
| EVO-03 | P1 | No bulk migrate, bulk cancel, or "list executions by pinned version" operation exists. | No |
| EVO-04 | P1 | Code workflows have no migration planner and no in-code versioning primitive. | No |
| EVO-05 | P2 | Schedules pin an exact version and cannot follow a tag. | No |
| EVO-06 | P2 | Strict contract-digest negotiation makes every contract-changing 1.x a lockstep cohort replacement, and no upgrade guide states which releases change the digest. | Documentation before 1.0 |
| EVO-07 | P2 | Three persisted-format version constants coexist without a documented relationship, and the engine-semantics hook has one branch. | No |
| EVO-08 | P3 | Feature 16 has an empty "Durable execution migrations" section and feature 07 does not mention the migration flow. | No |

### EVO-01 — Native operator pins break on descriptor edits

**Evidence:** `ExecutionPinPlanner::descriptor_digest` in
[engine/runtime/src/engine/wiring.rs](../../engine/runtime/src/engine/wiring.rs) hashes the canonical
JSON of the whole `OperatorDescriptor`. That struct, in
[engine/ports/src/ports/registry.rs](../../engine/host-api/src/ports/registry.rs), includes `label`,
`description`, `category`, `icon`, `config_schema`, `output_schema`, and `graph_rules`.
`Engine::validate_execution_pins` rebuilds the full pin set from the live registry and compares it
with `view.pins` by equality. On a mismatch the worker path calls `pause` with
`PINNED_DEPENDENCY_MISMATCH`. Native operators are compiled into the engine, so their descriptors
change only when the engine binary changes. No operation that re-pins a paused execution was found
in the control service, and `ResumePolicy` has no caller outside the domain crate.

**Confidence:** verified for the digest input, the equality check, and the pause; inferred for the
upgrade outcome, because no 1.0 → 1.x upgrade was executed.

**Impact:** Every user with live executions at upgrade time. A patch release that rewords a
description, adds an optional field to a native `config_schema`, or adds a serialized field to
`OperatorDescriptor` would pause all in-flight executions that use the affected operator, including
those waiting on timers, events, and human tasks, at their next delivery. The only documented exit
is per-execution migration, which EVO-02 shows does not refresh operator pins.

**Proposal:** Decide the pin contract before the first release fixes it in persisted state. Options
that do not conflict: (1) hash only the execution-relevant part of a native descriptor (kind,
schema version, required ports and assets) and keep presentation out of the digest; (2) add a
checked-in fixture of native descriptor digests so an accidental change fails
`./scripts/check.sh contracts`; (3) add an audited re-pin control for paused executions. Effort M.
Touches persisted state (the pin digest formula) and therefore feature 24. Worth an RFC.

### EVO-02 — Migration apply does not recompute dependency pins

**Evidence:** `MigrationPlan::apply_to` in
[engine/domain/src/workflow/migration.rs](../../engine/host-api/src/domain/workflow/migration.rs) replaces
`definition`, `definition_hash`, `program`, `pins.definition`, and `pins.definition_provenance`, then
remaps variables and node states. It does not touch `pins.operators`, `pins.packages`, or
`pins.assets`. `apply_claimed_migration` in
[hosting/src/embedded_host/control/migration.rs](../../hosting/src/embedded_host/control/migration.rs)
commits that view directly. The next delivery runs `validate_execution_pins`, which computes
expected pins from the new document.

**Confidence:** inferred from two verified code paths. The pin tests in
`engine/runtime/src/engine/wiring/tests.rs` change only the workflow version, not the operator set.

**Impact:** Users who migrate a waiting execution to a version that adds a node with an operator
kind the source did not use, or removes the last use of one. The migration receipt reports success
and the execution then pauses with a dependency mismatch.

**Proposal:** Recompute the pin set for the target document during `PlanMigration`, report an
unavailable operator as a blocker, and write the new pins in the same commit. Effort S–M. Changes
the content of a persisted migration commit, not its schema.

### EVO-03 — No fleet-level evolution operations

**Evidence:** `PlanMigration` and `ApplyMigration` take one execution. `BatchRecoveryAction` in
[engine/ports/src/ports/batch_recovery.rs](../../engine/host-api/src/ports/batch_recovery.rs) has two
variants, `RerunFromFailedNode` and `RestartAsNew`, and the
[batch recovery guide](../operations/batch-recovery.md) selects failed executions. No bulk cancel or
terminate handler was found in `hosting/src/embedded_host/control/`. Build retirement reports counts
"without exposing execution IDs" ([worker rollout](../operations/worker-rollout.md)).

**Confidence:** verified for the action enum and RPC list; inferred that visibility search can
filter by pinned version (not checked).

**Impact:** Operators who need to retire a workflow version with thousands of waiting executions
must script one plan and one apply per execution and handle plan expiry themselves.

**Proposal:** Add `Migrate`, `Cancel`, and `Terminate` actions to the existing batch ledger, reusing
its preview digest, breaker, and per-item receipts, and add a documented selector on pinned
workflow version. Effort M. Additive protobuf and CLI change; batch recovery is experimental today.

### EVO-04 — Code workflows cannot evolve in place

**Evidence:** `MigrationPlan::build_until` returns `workflow_format_not_supported` when the source
or target program is not Graph. [Feature 31](../features/31-code-extension.md) pins the owner and
artifact digest and says replay "rejects changed inputs"; it documents no patch or version-branch
command. Worker build pins keep an old build serving old executions (feature 16, "Worker deployment
selection").

**Confidence:** verified for the planner; inferred that no versioning command exists, from the
feature 31 command table.

**Impact:** Code workflow authors with long-lived executions must keep the old worker build running
until every pinned execution ends. There is no way to fix a bug in a waiting Code execution.

**Proposal:** Document the build-pinning model as the supported Code evolution strategy for 1.0,
and evaluate a replay-safe version marker command for 1.x. Effort S for documentation, L for the
command (Code command contract change).

### EVO-05 — Schedules cannot follow a tag

**Evidence:** `CreateScheduleRequest.workflow_version` in
[transport/proto/flektor_control_v1.proto](../../transport/proto/flektor_control_v1.proto) is one
string; `ensure_schedule_workflow` requires that exact registration, and
`start_and_settle_schedule_occurrence` passes it to `start_registered`
([hosting/src/embedded_host/schedules/dispatch.rs](../../hosting/src/embedded_host/schedules/dispatch.rs)).
Ordinary starts accept `registered_workflow_version_tag`.

**Confidence:** verified for the request shape and dispatch call; inferred that an occurrence fails
with `WORKFLOW_VERSION_DISABLED` after its version is disabled.

**Impact:** Teams that promote with tags must also update every schedule on each release.

**Proposal:** Accept a version tag on schedules and record the resolved version in the occurrence
receipt. Effort S–M. Additive protobuf field and persisted schedule field.

### EVO-06 — Engine upgrades are cohort replacements

**Evidence:** The [worker rollout guide](../operations/worker-rollout.md) states that a contract
bundle digest mismatch is rejected with `CONTRACT_DIGEST_MISMATCH` even when protocol ranges
overlap; the reason code is produced in
[transport/src/engine_service/conversion.rs](../../hosting/src/transport_impl/engine_service/conversion.rs).
The versioning policy does not say whether a minor or patch release may change the digest.

**Confidence:** verified for the rejection; inferred that most 1.x releases will change the digest.

**Impact:** Self-hosted users with remote workers. A rolling upgrade is not possible within one
cohort; old executions stay pinned to the old build until they finish or are migrated.

**Proposal:** Publish an upgrade guide that states, per release type, whether the contract digest
changes and what happens to pinned executions. Consider a compatibility set of accepted digests in
1.x. Effort S for the guide; M and a wire-contract review for the set.

### EVO-07 — Persisted-format versions are not explained together

**Evidence:** `DURABLE_SCHEMA_VERSION = 2` and `MIGRATION_BARRIER = 1` in
[engine/domain/src/utils/consts.rs](../../engine/host-api/src/domain/utils/consts.rs) are advertised in the
contract artifact; `NORMALIZED_SCHEMA_VERSION = 1` is written into execution views;
`DURABLE_CONTROL_SCHEMA_VERSION = 1` drives `DurableMigrationRegistry`, whose only published chain
is identity 1→1. Feature 24 says the PostgreSQL execution schema "requires version 1".
`Semantics::for_version` returns the same values for any version.

**Confidence:** verified for the constants; the contradiction between "2" and "version 1" is
unresolved (see Not established).

**Impact:** Maintainers planning the first format change, and operators reading negotiation output.

**Proposal:** Document which constant gates which record, and add a fixture that fails when a
persisted record changes without a version bump. Effort S. No contract change.

### EVO-08 — Documentation gaps

**Evidence:** [Feature 16](../features/16-runtime.md) contains the heading "Durable execution
migrations" with no body. [Feature 07](../features/07-workflow-definition-and-composition.md) says
changing a definition during execution "is not considered safe" and does not link the migration
flow. No guide describes an engine upgrade with live executions.

**Confidence:** verified.

**Impact:** Users discover migration only through the capability matrix or the CLI.

**Proposal:** Fill the feature 16 section and add one "evolving a workflow" guide. Effort S.

## Correct behavior verified in source

- Registration is immutable per version: the same digest is deduplicated and a different digest
  conflicts (`same_digest_is_deduplicated_and_tagged_lookup_is_immutable`).
- A running Graph execution carries its document, and its digest is re-verified before delivery.
- Tags move by compare-and-set with history; disabling a version rejects new starts only.
- A migration plan is read-only, bound to one revision, expires, and blocks on active leases,
  non-preserved waits, changed completed nodes without a mapping, and unmapped schema changes.
- Migration apply commits the view, journal event, control receipt, and migration receipt in one
  store operation, and a lost response is recoverable by command ID.
- `WORKFLOW_CALL` with `versionTag` resolves the tag when the node runs, so a parent picks up a
  promoted child; with `version` it is exact.

## Not established

- Whether a real 1.0 → 1.x upgrade pauses executions as EVO-01 predicts. It needs two engine builds
  over one PostgreSQL store.
- Whether a migrated execution with a changed operator set pauses (EVO-02). No test was written.
- Which record `DURABLE_SCHEMA_VERSION = 2` versions, and whether it disagrees with feature 24.
- Whether visibility search can select executions by pinned workflow version.
- How plugin-backed operator pins behave on plugin upgrade; feature 16 says those pins are not yet
  available for installed plugins.
- Open product question: should a waiting execution follow engine fixes automatically (re-pin by
  default) or stay frozen until an operator acts? The code currently chooses "frozen".

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P0 | Define the native operator pin digest and an upgrade re-pin path | EVO-01 | M | Persisted pins | Decision yes | Yes |
| P1 | Recompute pins during migration plan and apply | EVO-02 | S–M | Persisted commit content | No | With EVO-01 |
| P1 | Batch migrate, cancel, and terminate by pinned version | EVO-03 | M | Protobuf, CLI | No | Yes |
| P1 | Code workflow evolution strategy | EVO-04 | S doc / L feature | Code command contract | No | Yes (1.x) |
| P2 | Tag-following schedules | EVO-05 | S–M | Protobuf, persisted schedule | No | No |
| P2 | Engine upgrade guide and digest policy | EVO-06 | S | None for the guide | Guide yes | No |
| P2 | Explain persisted-format version constants | EVO-07 | S | None | No | No |
| P3 | Fill migration documentation | EVO-08 | S | None | No | No |
