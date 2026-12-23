# RFC REL-05 · Isolate release signing from builds

**Partially implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [trust bundle](../../hosting/trust-roots/first-party.json) and [registry operations guide](../security/plugin-registry-operations.md) distinguish an offline root from delegated release keys. Public CI and local builders increase the number of places where untrusted build output enters the release. The signer should receive only a verified, frozen inventory.

## Starting point

- **First task** — Verify trust roots and rehearse with disposable keys.
- **Required inputs** — [REL-02](RFC-REL-02-release-state.md), [OSS-13](RFC-OSS-13-protection.md), [OSS-14](RFC-OSS-14-actions.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Run `python scripts/internal/publish_plugin_packages.py --check --for-release` under the documented release toolchain. Resolve any mismatch between the runbook warning and the current certificate using this check. A pass proves neither possession of the private key nor completion of signing.
2. Keep the primary root and separate recovery material in existing encrypted offline storage. Use the certified delegated key for its permitted purpose. Check key ID, expiry, revocations and authorization for index and inventory separately. Do not put roots in CI, environment dumps or handoffs.
3. Review an allowlist of artifacts and hashes in a clean signing context. Use a trusted copy of the [inventory tool](../../scripts/internal/sign_release_artifacts.py). Never execute transferred build scripts in this context. Display the version, source, target coverage, index sequence and inventory digest for explicit approval.
4. Verify detached signatures from a separate unprivileged context against an independently trusted root. Publish public verification instructions and a fingerprint through an authenticated channel. A digest alongside an unsigned download alone is insufficient.
5. Restrict hosted signing to approved environments and trusted revisions. Keep fork jobs and untrusted caches outside this boundary. Support an isolated local ceremony with the same inventory if hosted execution is unavailable. Record platform trust separately. Test clean macOS and Windows downloads under default protections. If organizational policy requires unavailable platform signing or notarization, state the limitation and withhold that support claim. Never require paid certificates or advise disabling OS controls.

## Acceptance and evidence

Use disposable keys to exercise valid signing, wrong issuer, expired certificate, role mismatch, modified archive, revoked key and recovery. Check the handoff, logs and package contents for accidental secrets. Require zero production key access during rehearsal.

## Failure and recovery

Freeze promotion on suspected compromise. Follow the existing rotation and revocation procedure, preserve the sequence floor and require a newly approved inventory. Missing recovery material blocks release until a safe free recovery path exists.

## Implementation record (December 2026)

Initial state: the signer and its trust bundle existed. The tests used one bare key and two invalid bundles,
so no test covered revocation, expiry, or recovery.

The rehearsal found a defect. The signer accepted a release key whose root was revoked or expired, if
another root still had a valid key. It now rejects that key. The Rust verifier and the workflow check
already did.

### Evidence

- `publish_plugin_packages.py --check --for-release` passes: 15 packages, two active roots, and one release
  key that is valid until 2028-12-17. This does not prove possession of the private key.
- `test_sign_release_artifacts` has 9 passing tests. Each uses keys that it creates and deletes. No production
  key was read.

| Case | Result |
| --- | --- |
| Primary root revoked, recovery root signs | Old signature rejected, new signature accepted |
| Root expired, key revoked, or key expiry changed | Signing refused |
| Root key used as a release key, another key, or another issuer | Signing refused |
| Changed, missing, or additional file | Verification refused |

### Blocked and pending

- The key owner must run the ceremony, confirm the recovery copy, and publish the fingerprint through an
  authenticated channel.
- No binary has a platform signature. Clean macOS and Windows downloads were not tested, so the project must
  not claim that support.
