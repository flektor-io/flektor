# RFC REL-07 · Publish verified artifacts and recover partial releases

**Proposed · P0 · [Release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [manual release](../releasing/0.1.0-manual-runbook.md) stages a draft and publishes six runtimes before the SDK. GitHub and npm cannot commit a release atomically. A crash after any successful write can leave versions visible. Consume the verified multi-machine inventory, delegated signatures and independent registry generations.

## Starting point

- **First task** — Interrupt promotion in a local registry double.
- **Required inputs** — [REL-03](RFC-REL-03-builders.md), [REL-04](RFC-REL-04-public-distribution.md), [REL-05](RFC-REL-05-signing.md), [REL-06](RFC-REL-06-registry-renewal.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Before any write, verify the exact tag, source, fresh evidence, clean packaged consumer rehearsals, available names, free public npm permissions, anonymous distribution plan and signed inventory. Abort if a paid upgrade is required. Confirm the operator approves this inventory and destination.
2. Stage all allowlisted files in a draft with [immutable releases](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases) enabled where available. Download and verify every file. Publish immutable product assets before promoting the signed generation that references them. Verify anonymous access to both. A draft is insufficient.
3. Use interactive npm authentication with [two-factor protection](https://docs.npmjs.com/requiring-2fa-for-package-publishing-and-settings-modification/). Publish exact pretested runtime tarballs with public access and a candidate distribution tag. Check registry integrity and downloaded bytes for each. Publish the exact SDK tarball last under the candidate tag. These versions are already public.
4. Validate fresh installs on every target, then move the intended stable tags with the SDK last. Read back tags, record receipts, verify an unqualified installation and only then announce. Keep prerelease versions away from stable tags.
5. Journal every write intent and outcome. On unknown outcome query the provider. Reuse only identical bytes and identity. A differing existing version stops the process. Do not overwrite, unpublish or repeat a successful upload blindly.

## Acceptance and evidence

Start with local registry doubles and disposable credentials. Interrupt after each stage, including runtime three, SDK upload and stable tag movement. Confirm that repeated reconciliation causes no duplicate writes. Capture a public availability matrix with separate pending, verified and failed states.

## Failure and recovery

Freeze promotion on failure. Preserve downloads needed by existing locks. If necessary restore a prior verified distribution tag with authorization and issue a corrected version or higher registry generation. On a first release there may be no prior tag. Publish an accurate availability notice and withhold the stable claim.
