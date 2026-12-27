# Testing strategy (13)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Require positive evidence of exercised service scenarios. The Windows coverage helper test also failed reproducibly at the path representation boundary. Test counts alone obscure both problems.

## Scope and method

With PYTHONPATH=../internal in scripts/tests, python -B -m unittest test_check_configuration_inventory test_check_coverage_threshold test_check_source_concentration test_connector_promotion test_verify_quickstarts ran 62 tests, 61 passed and one failed. Read service fixtures, coverage shell and test targets. No new Rust suite count. See the [control matrix](ci-and-documentation-accuracy.md) for triggers.

## What works well

[COR-A01 and its invariant table](correctness-and-determinism.md) distinguish generated input tests, differential selection and service interleavings. Manual time, retry and compensation have a consumer example (`examples/quickstart/typescript/src/testing.test.js:12`, 47–51). [DEPLOY-05](../RFC/RFC-DEPLOY-05-recovery-upgrades.md) records real multi-Host fault injection. Loom bounds preemptions at three (`scripts/check.sh:596`–599). The mutation pilot selects state and planner files (`scripts/internal/run_mutants.sh:22`). Test reliability includes repeated suites and mutation, while fuzzing has per-target time budgets. None of these source observations establishes current execution.

## Findings

### TEST-A01 An unavailable database can count as a successful journal race test

P1 · Confirmed · S · Test infrastructure only.

`hosting/tests/postgres/postgres_terminal_wakeups.rs:57`–71 returns None if service tests are disabled or docker info fails. `hosting/tests/postgres/postgres_journal_patches.rs:30`–32 propagates None and 270–274 returns before any assertions. Even an explicit service request can therefore yield an ordinary successful test exit without a database. `.github/workflows/rust-quality.yml:478`–490 enables services but evaluates aggregate coverage separately. `scripts/internal/check_coverage.sh:31`–42 serializes test threads without a service receipt. No evidence that this skip occurred in the measured PR.

Keep inexpensive local opt-out. Fail a requested service lane when the dependency is unavailable and record one completed scenario per fixture class. Verify disabled, enabled without Docker and healthy Docker cases. [PLUG-A01](connectors-and-plugins.md) covers a distinct zero-selection problem.

### TEST-A02 The absolute path assertion assumes POSIX

P2 · Confirmed · S · Test only.

`scripts/tests/test_check_coverage_threshold.py:145`–153 expects /elsewhere/x.rs. `scripts/internal/check_coverage_threshold.py:46`–50 resolves the path before returning POSIX separators. Windows returned C:/elsewhere/x.rs. A correct external path therefore fails native validation.

Construct an absolute fixture outside the root on the current platform. Assert the drive survives when present and internal files stay relative. Run the same module on Windows and Linux.

## Already decided or rejected

Retain the bounded mutation pilot. Extend it to reverse compensation only after the focused assertion is in place. A flaky rerun would not fix the deterministic path failure.

## Open questions

Can a Linux service builder supply explicit completion counts for the compaction race and stale-fence cases?
