# RFC REL-07 · Publish verified artifacts and recover partial releases

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

In [release.yml](../../.github/workflows/release.yml) the native upload clears draft status, npm precedes production inventory signing and later jobs append files. Immutability would prevent that sequence. GitHub and npm cannot commit atomically. Use one signed inventory with explicit read-back and recovery.

## Starting point

- **First task** — Interrupt promotion in a local registry double.
- **Required inputs** — [REL-05](RFC-REL-05-signing.md), [REL-06](RFC-REL-06-registry-renewal.md), [REL-12](RFC-REL-12-ci.md), [REL-15](RFC-REL-15-npm-identity.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Before any write, verify the exact tag, source, fresh evidence, clean packaged consumer rehearsals, available names, free public npm permissions, anonymous distribution plan and signed inventory. Abort if a paid upgrade is required. Confirm the operator approves this inventory and destination.
2. Stage all allowlisted files in a draft with [immutable releases](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases) enabled where available. Download and verify every file. Publish immutable product assets only after all release uploads and inventory signing have completed, before promoting the signed generation that references them. Verify anonymous access to both. A draft is insufficient.
3. Use the verified npm publisher identity or the approved interactive [two-factor fallback](https://docs.npmjs.com/requiring-2fa-for-package-publishing-and-settings-modification/). Publish exact pretested runtime tarballs with public access and a candidate distribution tag. Check registry integrity and downloaded bytes for each. Publish the exact SDK tarball last under the candidate tag. These versions are already public.
4. Validate Bun first and Node.js independently on every claimed target. Reconcile any in-scope Cargo packages in dependency order. Validate fresh installs, then move the intended stable tags with the SDK last. Read back tags, record receipts, verify an unqualified installation and only then announce. Keep prerelease versions away from stable tags.
5. Journal every write intent and outcome. On unknown outcome query the provider. Reuse only identical bytes and identity. A differing existing version stops the process. Do not overwrite, unpublish or repeat a successful upload blindly.

## Acceptance and evidence

Start with local registry doubles and disposable credentials. Interrupt after each stage, including runtime three, SDK upload and stable tag movement. Confirm that repeated reconciliation causes no duplicate writes. Capture a public availability matrix with separate pending, verified and failed states.

## Failure and recovery

Freeze promotion on failure. Preserve downloads needed by existing locks. If necessary restore a prior verified distribution tag with authorization and issue a corrected version or higher registry generation. On a first release there may be no prior tag. Publish an accurate availability notice and withhold the stable claim.

## Implementation record (December 2026)

Initial state: the workflow made the release public and uploaded the npm packages before it signed the
inventory. A signing failure left public packages without a signed inventory, and an immutable release
would have rejected the later uploads.

The order is now: draft, signature, upload of the complete set, download and verification, public release,
npm packages, plugin index, and Pages. The signing job used no npm output, so the old dependency had no
purpose. The [runbook](../releasing/1.0-manual-runbook.md) describes the new order. The
[first-release runbook](../releasing/0.1.0-manual-runbook.md) already signed the set first.

### Evidence

- `test_nothing_is_public_before_the_signed_set_is_complete` follows the job dependencies. It fails if a job
  that publishes can run before the signed upload.
- [`release_state.py`](../../scripts/internal/release_state.py) compares each npm version with the registry
  before an upload. It skips identical bytes and stops on different bytes. Its tests use a registry double.
- `test_release_workflow`, `test_workflow_trust`, and `test_release_license_workflow` pass.

### Not covered

- No test interrupts the complete workflow after each stage. No job of this workflow has run.

### Owner decision, 2026-12-24

The workflow and the runbooks publish with the npm tag `candidate`. The owner moves `latest` with
`npm dist-tag` after the registry checks and a clean install. npm points `latest` at the first version of a
new package regardless of the tag, so this protects releases after the first one.
