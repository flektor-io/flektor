# RFC OSS-16 · Restore verifiable compatibility references

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [compatibility manifest](../../api/compatibility-baseline.json) names historical Rust and protocol commits. The [resolver](../../scripts/internal/compatibility_baseline.py) tries baseline tags when commits are unavailable. The initial review could not resolve the Rust commit and the remote advertised neither fallback tag. Check both surfaces independently.

## Starting point

- **First task** — Resolve both historical references from a fresh clone.
- **Required inputs** — None.
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. In a clean clone record the candidate SHA and inspect the manifest, [SemVer reference](../../api/semver-baseline.txt), hardcoded initial references and [contract guide](../features/24-versioning-compatibility-and-contracts.md). Check clone depth and the availability of both commits and their fallback refs. Keep an unavailable baseline distinct from an incompatible change.
2. Recover authentic objects from authorized archives or known clones if possible. Verify identity, expected contents and ancestry rules before proposing restoration. Never attach an old reference name to arbitrary new bytes or publish unrelated private history.
3. If recovery is impossible, request an explicit pre-publication baseline decision. Record the loss of historical comparability, selected reviewed revision and API and protobuf evidence. Change the owning policy, reference files, scripts and tests together. Regenerate derived outputs through their owners.
4. Exercise `python3 scripts/internal/compatibility_baseline.py --for-release-tag v0.1.0` in fresh full and CI-style clones. Validate the API, SemVer, contracts and protobuf checks required by policy. Model post-publication comparison against the immutable initial tag without creating it in production.

## Acceptance and evidence

Require a pass with known-good independent references and a useful failure for a missing object, incorrect tag, unsupported baseline transition and incompatible fixture. Confirm a shallow checkout cannot silently skip a required comparison. Archive resolution evidence for each surface.

## Failure and recovery

Keep promotion blocked if authenticity or policy approval is missing. Restore previously verified references only as a consistent set. Never suppress a required compatibility test to obtain a green build.

## Implementation record

Recorded on 2026-12-23. No reference, policy, or script changed: the earlier problem is resolved in the
current sources.

| Check | Result |
| --- | --- |
| Rust and protocol references | Both are `9986c0e620de6d4097f93bc5b175d41b7fe45f23` in the manifest and in `api/semver-baseline.txt` |
| Public history | An anonymous clone contains the commit. It is an ancestor of `main` and `dev` |
| Fresh full clone, `--for-release-tag v0.1.0` | Passed |
| Shallow clone with depth 1 | Exit status 1. The message asks for the complete history |
| CI checkouts that compare versions | `contracts.yml`, `release.yml`, and `rust-quality.yml` use `fetch-depth: 0` |
| `check_proto_breaking.sh` with Buf 1.76.0 on Linux | The three protobuf modules match the baseline |
| `test_compatibility_baseline` and `test_schema_compatibility` | 33 tests passed on Windows |

The tests cover a missing commit, a reference outside the history, a reference that changed for one
surface, a wrong release tag, and the comparison with a tag after publication.

**Limit.** The baseline is the first commit of the consolidated public history. A comparison finds changes
made after it, not changes made before it.

### Candidate evidence, 2026-12-27

Candidate `d63e0809ade3573e69e08a73c19506c07784ffef`, checked in a fresh full clone on Linux.

| Check | Result |
| --- | --- |
| `compatibility_baseline.py --for-release-tag v0.1.0` | Passed |
| `check_proto_breaking.sh` with Buf 1.76.0 | The three protobuf modules match the baseline |
| `test_compatibility_baseline` and `test_schema_compatibility` | 34 tests passed |
| `check.sh contracts`, Rust checks with Bun 1.5.0 | Passed |
| TypeScript SDK tests in `packages/sdk` | 180 passed, 1 exceeded the 5 s default limit, 17 skipped |
| The same slow test, `hostOptionsCorpus`, with a longer limit | Passed |
| The TypeScript contract steps that follow the tests | Passed |
| `check.sh semver` in CI | Prints the explicit pre-publication skip and compares nothing |

The following two runs used `34b072099d9d0ec035cfb758b0c60e91f8264736`. The files under `api/`
and `sdk/rust/` are the same in both revisions.

| Check | Result |
| --- | --- |
| `check.sh api` | The public API snapshots match |
| `cargo-semver-checks` 0.50.0, `flektor-sdk` against the baseline, default features | 196 checks passed |
| The same comparison with all features | 192 checks passed and 4 failed |

The four failures with all features are `enum_struct_variant_field_added`,
`function_parameter_count_changed`, `method_parameter_count_changed`, and `struct_pub_field_missing`.
They are changes to an API that has not been published, so the policy in
[feature 24](../features/24-versioning-compatibility-and-contracts.md) does not block them. After
publication, the comparison starts from the `v0.1.0` tag.
