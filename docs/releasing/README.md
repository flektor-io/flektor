# Release checklist

Use this checklist with the repository's [release guide](../../RELEASE.md) and
[versioning policy](../reference/versioning-policy.md). The scope block below is checked against the
first-release package allowlist, native SDK inventory, CLI manifest, and first-party connector
catalog. Native Host packages include every released TypeScript target; plugin artifacts retain
their separate signed target catalog.

For the first npm publication of `@flektor-io/kernel` and `@flektor-io/sdk`, follow the
[manual registry publication guide](1.0-manual-registry-publication.md). Cargo publication is
deferred to a separate owner decision. The complete
release runbook remains in [1.0 manual runbook](1.0-manual-runbook.md).

<!-- BEGIN FIRST RELEASE SCOPE -->
```json
{
  "sdkPackages": [
    "@flektor-io/kernel",
    "@flektor-io/sdk"
  ],
  "runtimeTargets": [
    "aarch64-apple-darwin",
    "aarch64-pc-windows-msvc",
    "aarch64-unknown-linux-gnu",
    "aarch64-unknown-linux-musl",
    "x86_64-pc-windows-msvc",
    "x86_64-unknown-linux-gnu",
    "x86_64-unknown-linux-musl"
  ],
  "cli": ["flektorctl"],
  "connectors": [
    "flektor-cache",
    "flektor-data-plane",
    "flektor-data-validation",
    "flektor-dataframe",
    "flektor-decision-table",
    "flektor-docker",
    "flektor-http",
    "flektor-kubernetes",
    "flektor-messaging",
    "flektor-python",
    "flektor-reconcile",
    "flektor-s3",
    "flektor-shell",
    "flektor-sql",
    "flektor-ssh"
  ]
}
```
<!-- END FIRST RELEASE SCOPE -->

## Prepare and validate

1. Confirm registry access and the protected environment controls supported by the current private
   repository plan in the [manual runbook](1.0-manual-runbook.md). The initial npm-only publication
   uses the owner-authenticated 2FA path in the [manual registry guide](1.0-manual-registry-publication.md).
2. Set package versions with `python3 scripts/internal/release_version.py --set X.Y.Z`.
3. Generate release notes and the changelog with `scripts/internal/release_notes.py` and
   `./scripts/check.sh changelog --release X.Y.Z`.
4. Build the complete artifact set and verify it with
   `python3 scripts/internal/artifact_sizes.py --profile release --check`.
5. Run `./scripts/check.sh`, `./scripts/check.sh security-static`, and the API, contract,
   generated-file, dependency, and MSRV checks.
6. Build the native Rust profiles and test clean TypeScript consumers on every supported target.

The npm workflow uses GitHub OIDC and npm Trusted Publishing. Because this repository remains
private, npm does not create npm provenance attestations for its public packages. GitHub Artifact
Attestations for private repositories require Enterprise Cloud, so the release instead signs the
complete artifact inventory, SBOMs, candidate checksums, and validation run identity with the
root-certified Ed25519 release key. Maintainers verify this inventory and the clean-consumer smoke
results before publication.

Include the current Core, Extended, and Incubating support statement in the release notes and verify
that its labels match `contracts/1.0.0/sdk-capability-matrix.json` and
`contracts/1.0.0/connector-status.json`. Remove the transitional unprefixed Rust aliases for
Incubating features before the first registry publication; retain the deprecated `graph` alias only
under its separate SDK-07 removal schedule. Do not describe an Incubating entry as a supported
integration merely because its source is present in the workspace.

## Publish

Dispatch `.github/workflows/release.yml` with an existing tag and `confirm=VALIDATE`. After the
validation run succeeds, dispatch the same tag with `confirm=PUBLISH`, its successful run ID, and
the certified release key ID. The workflow verifies the tag commit and reuses the validated
artifacts. Complete publication within 14 days or validate again.

Review the two npm packages, checksums, provenance, SBOMs, signed connector metadata, release assets,
and clean-consumer installation results. Never overwrite an immutable registry version. If
publication partially succeeds, inspect each registry before retrying.

## Failure handling

Published registry versions are immutable. Do not attempt an in-place rollback or overwrite. For a
partial publication, maintainers compare registry state with the validated artifacts and decide
whether to complete publication or retire the release tag and announcement. A correction ships as a
new patch version; retirement does not erase artifacts already present in a registry.

### Patch and recovery procedure

1. Stop publication after any digest mismatch or unexpected registry state. Record the successful
   and failed destinations, artifact digests, validation run, and immutable subjects already
   published. Do not retry with rebuilt bytes.
2. Decide whether to complete the exact validated candidate or retire the release. Check each
   registry and the public runtime assets directly before taking action; an interrupted workflow
   does not prove that a destination is unchanged.
3. If a published version is defective, warn consumers using the registry's non-destructive
   controls: yank affected Rust crate versions with `cargo yank`, and deprecate affected npm
   versions with `npm deprecate`. These controls do not delete or replace the published bytes.
   Retire the matching release announcement where appropriate, but do not move or recreate its
   tag and do not replace runtime files under the same version.
4. Correct the source and prepare the next patch version. Regenerate release notes and changelog,
   update the SDK version pins and quickstart examples, and build seven universal native Host
   archives for the TypeScript targets in the new tag, mapping each to three logical profiles.
   Validate checksums, signatures, provenance, SBOMs, clean consumers, the active owner-approved SDK
   tarball ceiling, registry acceptance, and offline startup from
   embedded archives before publication.
5. Publish in the order in the runbook: make the validated runtime release assets public, then publish
   `@flektor-io/kernel` followed by `@flektor-io/sdk`. Cargo publication remains deferred. Verify each
   npm checksum and the final signed inventory. If any immutable subject differs, stop and use another
   patch version.

For a package that was not yet published, do not yank or deprecate it; resume only when the
validated artifact and current registry state match exactly. The release owner records the incident,
consumer guidance, affected versions, and recovery decision in the release evidence.

### Source and repository hygiene

Keep repository guidance (`.agents/`), shared editor settings (`.vscode/`), and the skills lockfile
as development inputs; package assembly uses explicit file lists and does not ship them. Python
bytecode caches are generated output and must not be tracked. The baseline `.DS_Store` remains
tracked for repository-history compatibility and is excluded from release packages. Ignore rules
must name only paths that still exist in this workspace; removed Go, JVM, and Python SDK paths are
not release inputs.
