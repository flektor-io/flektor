# TEST-02: Property tests for the engine state machines and blocking coverage

**Outcome:** Implemented.

**Context:** The workspace has about 6,600 test attributes but 24 proptest! blocks. Planners, reducers, sagas, and canonicalization fail on combinations that example tests rarely cover. Coverage has an 85% floor, but the CI coverage job runs with continue-on-error: true.

**Decision:** Complete 2026-12-05. All five work packages are implemented. Focused property and mutation suites pass; the measured core-ring coverage result remains pending CI for the closing commit.

**Evidence:** Focused tests passed: benchmark generator (1 test, 24 cases), planner readiness (1 test, 48 cases), Host API timeline, history-cap, and canonical-digest properties (1 test each; 48, 48, and 64 cases), runtime saga and replay-equivalence properties (1 test each; 48 and 16 cases), the readiness module suite (10 tests), and the external SDK replay consumer (1 test). ./scripts/check.sh mutants passed for both owner-focused runs: planner readiness completed in 68 seconds with 0 surviving mutants; the incident module completed in 843 seconds with 0 surviving mutants. sh -n scripts/internal/run_mutants.sh, JSON parsing for the core coverage target, and git diff --check passed. The…

**Consequences:** Test-only.

**Source:** [`docs/RFC/RFC-TEST-02-property-tests-and-blocking-coverage.md`](../../RFC/RFC-TEST-02-property-tests-and-blocking-coverage.md). **Related commit:** ["550eb63accf8"](https://github.com/flektor-io/flektor/commit/550eb63accf826360cf7ce2a9048c0a63776f27d).
