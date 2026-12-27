# API contracts and evolution (8, 26)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Both rollout guides would exclude a draft peer that the standard Host deliberately recognizes. Preserve the exception precisely. It says nothing about which persisted state an older binary can open.

## Scope and method

Compared contract JSON, compiled constants, negotiation branches, feature definitions, migration inputs and operating guides using Get-Content and rg. Found one compatible digest. No published binary pair or live upgrade attempted.

## What works well

The Host checks product and error catalog versions after digest selection (`hosting/src/transport_impl/engine_service.rs:1495`–1505). Operators can distinguish CONTRACT_DIGEST_MISMATCH from later negotiation failures. Rust separates authoring by default from client and runtime profiles (`sdk/rust/Cargo.toml:24`–34). A consumer wanting local execution must select runtime explicitly. The control migration chain takes minimum, barrier and current versions (`engine/host-api/src/durable_migration.rs:145`–147).

## Findings

### API-A01 Both rollout procedures incorrectly require identical digests

P1 · Confirmed · S · No wire change.

`docs/operations/engine-upgrades.md:11` and `docs/operations/worker-rollout.md:9`–10 say the list is empty. `contracts/1.0.0/contract.json:5`–7 and `hosting/src/transport_impl/contract_bundle.rs:6`–7 contain one draft digest. engine_service.rs 1485–1494 supplies that list only for the built-in server digest. Lines 1551–1562 try equality then membership. An operator could drain a usable worker cohort unnecessarily. A custom digest does not inherit the exception.

Replace the hard-coded count in both procedures with a lookup against the deployed bundle. Explain the pre-release exception in feature 24 only. Verify current, listed draft and unrelated peers with otherwise valid product and error versions. Repeat with a custom server digest and check the mismatch code. Include `contracts/1.0.0/fixtures/compat/baseline/transcripts/negotiate.json:20` in the reader walkthrough.

### Expensive to change after publication

- Preserve stable error codes and catalog negotiation independently of display text. Test clients that branch on codes.
- Freeze default features and minimal consumer manifests. Enabling runtime transitively would change dependency and build requirements.
- Keep normalized snapshot, durable control and engine artifact versions distinct (`docs/features/24-versioning-compatibility-and-contracts.md:156`–169). Capture a baseline database with an active timer, pending delivery and pinned operator before the next release. A worker handshake cannot validate those records.
- Preserve operator identity semantics (feature 24 lines 179–182). For a new writer, deploy compatible readers first, keep old workers ready for pinned runs, move new starts gradually and exercise rollback after a new write. If the old reader rejects that record, stop writer rollout and use a tested recovery plan. Reverting placement alone leaves existing pins intact (`docs/operations/worker-rollout.md:21`–24).

## Already decided or rejected

SDK-11 deliberately retained a draft digest (feature 24 lines 171–177). [DEPLOY-05](../RFC/RFC-DEPLOY-05-recovery-upgrades.md) already records the missing real upgrade pair and isolated restore evidence. No claim of compatibility with an earlier registry release. Execution migration requires its own target and revision checks (`docs/operations/engine-upgrades.md:44`–62).

## Open questions

Will the next release guarantee rollback after new-format writes or require a forward repair after that boundary?
