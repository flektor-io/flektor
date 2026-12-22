# RFC REL-15 · Verify npm trusted publishing before launch

**Proposed · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [publish-npm job](../../.github/workflows/release.yml) already requests an OIDC identity token and publishes seven public packages. The [manual runbook](../releasing/0.1.0-manual-runbook.md) uses account login. Verify both paths before launch. npm is a publication channel for Bun and Node.js consumers. The publisher CLI does not determine the application runtime.

## Starting point

- **First task** — Compare publisher identity with builder evidence.
- **Required inputs** — [REL-02](RFC-REL-02-release-state.md), [OSS-13](RFC-OSS-13-protection.md), [OSS-14](RFC-OSS-14-actions.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Recheck [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/) for provider, runner, CLI, repository metadata, package eligibility and first-publish restrictions. Confirm a free [public organization plan](https://docs.npmjs.com/creating-an-organization/) and account recovery. Do not assume a private repository or personal runner supports provenance.
2. Map each package to its authorized publisher. Check the exact owner, repository, release workflow filename and npm environment against each binding on a free standard hosted runner. Verify first-package eligibility separately. If necessary plan an explicitly authorized initial two-factor publication before configuring subsequent OIDC updates. Stop if a vendor requires a paid plan, new billing authorization or a misleading repository field.
3. Restrict workflow changes and invocation to reviewed identities. Pin dependencies, grant minimal permissions, request short-lived identity only in the publish step and disallow untrusted pull request execution. Require approval of the signed inventory digest before publishing. Keep code signing keys outside the workflow.
4. Verify exact downloaded tarballs against the independently signed inventory before upload. Verify the same tarballs passed Bun and Node.js consumer checks. Avoid lifecycle scripts from staged packages. Preserve candidate tags, ordering, registry read-back and partial-write reconciliation. Never replace the validated tarball with a rebuild.
5. Record distinct claims for who authorized publication, which system uploaded bytes and where the build happened. A hosted uploader cannot prove a local compilation occurred on a hosted runner. Publish only verifiable provenance claims.

## Acceptance and evidence

Use local fixtures for wrong workflow identity, swapped tarball, expired authorization, missing identity and exhausted Actions quota. Prove that the supported local two-factor route can still satisfy the package policy. No paid runner, persistent automation token or live npm write is needed to evaluate the design.

## Failure and recovery

Retain interactive publication if any eligibility or recovery condition fails. Revoke a misconfigured binding through the authorized account owner and recheck previous receipts. Do not weaken two-factor requirements to restore automation.
