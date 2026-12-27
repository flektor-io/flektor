# Correctness and determinism (2)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

The sampled tests distinguish replay divergence, stale writers and ordering. The direct reverse-compensation test exercises a single completed step, which cannot distinguish forward from reverse iteration.

## Scope and method

Read implementation and test bodies with Get-Content and rg. The following are source assertions or exercised cases. None was executed for this report. Database coverage requires service setup. See [TEST-A01](testing-strategy.md).

## What works well

| Invariant | Regression evidence |
|---|---|
| Object key order is immaterial while array order matters | `engine/host-api/src/domain/utils/canonical_json.rs:204` exercises nested sorting and arrays. `engine/host-api/src/domain/workflow/document/hash.rs:311`–330 compares both definition and semantic hashes across reordered, spaced JSON with generated integers and booleans. |
| A migration changing terminal status diverges | `engine/runtime/src/adapters/replay/model.rs:1777`–1784 changes completed to failed and expects MigrationDiverged. |
| Compaction preserves the retained suffix during commits | `hosting/tests/postgres/postgres_journal_patches.rs:270`–284 joins commit and compaction for 30 steps and checks restored views. The storage implementation locks the execution and materializes the first retained patch before deletion (`hosting/src/storage_postgres_implementation/journal.rs:504`–538). |
| Command identity is scoped and altered fingerprints conflict | `hosting/tests/postgres/postgres_command_receipts.rs:424` exercises shared command IDs across scopes and concurrent attempts. |
| A stale fence cannot authorize a commit | `hosting/tests/postgres/postgres_conformance.rs:1655` exercises a stale lock token. This does not guarantee exactly-once external effects. |
| Equal deadlines preserve reference selection | `engine/runtime/src/local/volatile/job_queue/differential_tests.rs:160` exercises 180 equal timestamps on one or many executions and five batch limits. |
| Pending and restart planning do not duplicate an initial ready node | `engine/core/src/application/plan/readiness.rs:222`–237 expects one initial job, empty subsequent frontiers and Running. |
| Kernel rejects unsupported or exhausted inputs | `engine/core/tests/kernel_v1.rs:32`–42 runs six fixture cases. |
| Failed control bodies select applicable undo handlers | See COR-A01 for the limit of the assertion. |

## Findings

### COR-A01 A forward traversal would survive the direct reverse-order test

P2 · Confirmed for the named tests · S · Test only.

`engine/runtime/src/engine/control/commands.rs:509` walks completion_order in reverse, skipping missing bodies and descriptors. `engine/runtime/src/engine/control/commands/tests.rs:355`–363 supplies only [0]. The apparent counterexample at 1548 includes [0,1,9] but only one usable undo descriptor and expects one result. The two-index case at 514 exercises finally failure. These fixtures allow an ordering regression to pass locally when two dependent effects need unwinding. No runtime defect or suite-wide absence inferred.

Add two valid completed effects and a failing third step. Check both the first queued undo and the remaining sequence after completing it. Verify the case fails with forward iteration in a disposable test build and passes with current code.

## Already decided or rejected

[PERF-06](../RFC/RFC-PERF-06-timer-selection.md) already adopted bounded selection with differential evidence. [PERF-17](../RFC/RFC-PERF-17-durable-journal.md) already addresses compaction. Neither requires reopening based on this sample.

## Open questions

Can the service-backed assertions be repeated with an explicit database provisioning receipt on the release builder?
