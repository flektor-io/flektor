# RFC REL-06 · Renew the registry without rebuilding plugins

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [publisher](../../scripts/internal/publish_plugin_packages.py) sets index expiry to generation time plus 30 days. [Verification](../../hosting/src/plugin_manager/verification.rs) distinguishes a new online acceptance from a cached offline reuse. New users can lose access while every package remains unchanged. Use the independent public metadata channel and isolated signer.

## Starting point

- **First task** — Advance a test generation across expiry.
- **Required inputs** — [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Use a read-only daily Actions check and schedule a local renewal reminder every 14 days and warn again at seven and two days remaining. Show expiry in operator status. This means about 26 small renewals per year, with no automatic access to keys or new product tag.
2. Read the published pair through the [fetcher](../../scripts/internal/fetch_plugin_registry.py). Validate signature, official identity, key status and sequence against the protected local floor and last digest. A network failure, denied access, partial pair or missing history cannot authorize sequence one. Require independent confirmation of a never-published registry for initial bootstrap.
3. Under a single-writer lock, copy verified entries, immutable URLs, digests, next roots and revocations. Advance the sequence, refresh timestamps and sign exact bytes. Recheck the predecessor immediately before promotion. Reject unexpected changes or concurrent publication.
4. Stage the signed pair in an immutable generation directory. Under the shared Pages lock combine it with the latest verified documentation, promote both current files together and check anonymous reads. Leave product release snapshots intact. Retry a racing current pointer as a complete pair with a bounded limit. Never accept a mixed pair.
5. Persist the new floor and receipt. Existing offline locks retain their verified acceptance time and known revocations. For connected locks pinned to an older digest, document deliberate re-resolution and review of the new lock before expiry. Never silently rewrite a project during startup.

## Acceptance and evidence

Test a missed scheduled run, concurrent docs update and unavailable signing environment. Use a controllable clock at days 0, 14, 29 and 31. Verify fresh installs after renewal, rejection of expired fresh metadata, valid previously prepared offline reuse, revoked keys, conflicting same-sequence bytes and rollback. Require zero compiler invocations and identical package digests.

## Failure and recovery

On missed expiry freeze new promotion, recover authenticated history using the [operator procedure](../security/plugin-registry-operations.md) and issue a higher authorized generation. Never reset the ledger or disable expiry. Keep diagnostics available without exposing key material.

## Implementation record (December 2026)

Initial state: the index expired after 30 days and only a complete release could replace it.

[`renew_plugin_index.py`](../../scripts/internal/renew_plugin_index.py) has two commands. `status` reads the
public pair and reports `current`, `due` at 14 days, `warning` at seven days left, `urgent` at two, or
`expired`. `prepare` verifies the public pair and the recorded sequence floor, copies every record, and
writes the next unsigned generation. It has no access to a key. The
[operations guide](../security/plugin-registry-operations.md) describes signature, promotion, and read-back.

### Evidence

| Criterion | Test |
| --- | --- |
| Clock at days 0, 14, 29, and 31 | `test_status_follows_a_controlled_clock` |
| Missed renewal | `test_renewal_changes_only_the_sequence_and_the_dates`, day 31 |
| Identical packages and no compiler | The same test: only the sequence and two dates change |
| Concurrent renewal and documentation change | `test_only_one_of_two_concurrent_renewals_is_promoted` and the Pages tests |
| Rollback, or other bytes for one sequence | `test_an_older_or_different_history_is_refused` |
| Offline reuse after expiry, and revoked keys | `offline_index_reuse_keeps_the_accepted_sequence_after_metadata_expires` and `emergency_revocation_end_to_end` in `flektor-host` |

### Not covered

- No schedule runs `status`. `test_workflow_trust` permits only manual maintenance workflows, and no public
  index exists yet. The command answered "no public plugin index exists" on the real address.
- A connected project whose lock pins an expired index must resolve again. PLUGIN-02 records that decision.
