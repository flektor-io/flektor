# RFC REL-02 · Freeze inputs and resume interrupted work

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [manual runbook](../releasing/0.1.0-manual-runbook.md) transfers files across builders. [RELEASE.md](../../RELEASE.md) requires promotion of the exact validated inventory. A local directory name alone cannot establish which inputs produced a file. Consume the local command interface and persist its decisions.

## Starting point

- **First task** — Define the plan, journal and invalidation rules.
- **Required inputs** — [REL-01](RFC-REL-01-local-orchestrator.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Freeze a versioned plan containing the product version, intended tag, full source commit, clean tree digest, lockfile and catalog digests, profiles, toolchain and image identities, matrix, expected artifact IDs and required validations. Hash the canonical plan using the existing inventory conventions. Separate build identity from the later signed inventory.
2. Store a per-plan journal outside tracked source. Record step, target, input digest, output paths relative to staging, sizes, hashes, evidence expiry and outcome. Keep credentials, private paths and machine transcripts out of exported records.
3. Use one coordinator lock, per-builder result files and atomic replacement. A step advances from pending to running to verified or failed. A crash during a remote write leaves an unknown outcome requiring a read-back before retry. Record approvals against the exact inventory digest.
4. On resume, validate every reused result against the plan. An incomplete transfer invalidates that target and dependent stages. A different commit or changed matrix begins a distinct plan. A changed inventory invalidates approvals. Revalidate expired evidence against preserved artifacts.
5. For hosted work record repository, workflow, run ID, attempt and source ref. Verify the plan and exact candidate across VALIDATE and PUBLISH. An expired CI artifact requires renewed validation. Preserve independent local receipts for a separately approved local path. Keep the last verified generation and receipts on existing local storage with a separate backup. Reject concurrent promotion of the same version. Never use a paid artifact store to recover local state.

## Acceptance and evidence

Reject an unrelated successful run and an expired artifact. Inject a crash after writing bytes but before journal commit, change one byte, remove a target, move the checkout and race two coordinators. A clean retry must preserve identical artifact hashes and perform zero duplicate remote writes. A stale tag or unknown schema must stop before promotion.

## Failure and recovery

Quarantine unreadable state and reconstruct it from verified receipts and local artifacts. If identity cannot be proved, start a fresh candidate and reconcile any existing public versions before authorizing a write.
