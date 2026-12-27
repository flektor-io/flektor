# RFC IMP-02 · Require a working database when service tests are requested

**Proposed · P1 · S · Host integration tests**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [TEST-A01](../analysis/testing-strategy.md)

## Problem and evidence

The [database fixture](../../hosting/tests/postgres/postgres_terminal_wakeups.rs) returns None both for opt-out and an unavailable Docker daemon. The [journal race](../../hosting/tests/postgres/postgres_journal_patches.rs) then returns successfully before comparing a single retained view. Aggregate coverage cannot certify that race.

## Starting point

**First task** — Trace callers of start_database and classify intentional local opt-out, explicit service mode and provisioning failure.

**Dependencies** — None.

## Proposal

1. Keep the inexpensive local path when FLEKTOR_TEST_SERVICES is unset. When explicitly enabled, distinguish daemon failure from opt-out and propagate setup errors with sanitized diagnostics.
2. In the service lane, record the provisioned database version and completion of the compaction race, stale-fence and scoped receipt cases. Count completion after assertions. Keep a missing case distinct from a failed case.
3. Review the [coverage job](../../.github/workflows/rust-quality.yml) separately. A required service result must survive coverage upload and any continue-on-error handling.

## Acceptance and evidence

Run without services, with requested services and an unavailable daemon, then with a healthy database. Expect an explicit opt-out, a failing service check and three named completions respectively. Verify all 30 interleavings attempted by the journal loop reach the retained-view assertion. Inject one startup failure and one assertion failure. Neither may yield a successful receipt.

## Compatibility and rollback

Only test infrastructure changes. Preserve local developer behavior. If a runner cannot provision Docker, mark that evidence pending and rerun on a service builder. Revert reporting changes separately from fixture behavior.
