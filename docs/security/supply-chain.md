# Release supply chain

The release pipeline stages the Rust SDK crates, the TypeScript SDK tarball, native runtime
archives, the CLI, and connector packages. It generates CycloneDX SBOMs for the staged artifacts,
checks each document against the schema and its lockfile, and rejects secrets and runner-local
paths. It signs the release inventory and compares published Rust and npm package bytes with the
staged artifacts. The validation proof records the
release tag, source commit, workflow run, and attempt. `PUBLISH` places that proof and the exact
candidate digest manifest inside the release inventory before signing every release file with the
root-certified Ed25519 key.

This repository stays private on GitHub Free. GitHub documents Artifact Attestations for private
repositories as an Enterprise Cloud feature, so the release does not depend on `actions/attest` or
`gh attestation verify` ([GitHub Artifact Attestations](https://github.com/actions/attest)). The
certified signature binds the public validation identity, SBOMs, and artifact digests to the complete
downloadable inventory.

The Rust dependency graph comes from `cargo-cyclonedx`; packaged artifacts and the TypeScript lock
graph are scanned with Syft. CycloneDX CLI merges and validates the results. `cargo-about` supplies
the Rust license texts used for notices. Tool versions are pinned in CI and documented in
[`scripts/README.md`](../../scripts/README.md).

Download and verify the signed inventory and validation identity. The trust roots must come from
the tagged Flektor source tree:

```sh
release_dir="target/flektor-release-v1.0.0"
mkdir -p "$release_dir"
gh release download v1.0.0 --repo flektor-io/flektor --dir "$release_dir"
python3 scripts/internal/sign_release_artifacts.py verify \
  --root "$release_dir" \
  --trust-roots hosting/trust-roots/first-party.json
```

The signed inventory covers every published file, including the `.crate` and `.tgz` archives,
CycloneDX SBOMs, native runtimes, the validation-run identity, and its candidate digest manifest.
Registry checks compare published package bytes with the same validated candidate before release
finalization.

Generate and validate SBOMs locally after staging release artifacts:

```sh
python3 scripts/internal/generate_sboms.py --plan release --dry-run
python3 scripts/internal/generate_sboms.py --plan release \
  --artifact-root target/release-artifacts \
  --output-root target/supply-chain
```

The dry run checks the artifact matrix. A full run requires the staged Rust and npm packages,
native runtime archives, connector packages, and CLI archives. The generator reconciles the SBOM
with package metadata and fails if a locked component is missing or the CycloneDX validation fails.

## Licenses

The Rust crates and npm package include the root MIT `LICENSE` and generated
`THIRD-PARTY-NOTICES.txt`. Native runtime archives include their target-specific notices. Rust
notices use the selected registry license text from the pinned `cargo-about` policy; TypeScript
notices use locked package metadata and the package license files. Unknown or disallowed licenses
fail the release check.

The shared dependency policy is in [`deny.toml`](../../deny.toml). The opt-in DataFrame provider
currently requires `xxhash-rust` 0.8.21 under BSL-1.0; its exact-version exception is mirrored in
`about.toml` and `license-policy.toml` and expires on 2027-05-03. Remove it when the Polars
dependency no longer requires that version. The same graph temporarily ignores RUSTSEC-2026-0194,
RUSTSEC-2026-0195, and RUSTSEC-2025-0141 in `deny.toml` and `.cargo/audit.toml`, with reasons
recorded beside each exception.

Regenerate or check third-party notices with the commands in
[`scripts/README.md`](../../scripts/README.md). The release workflow attaches the component license
report; unknown identifiers and licenses outside the policy fail publication.
