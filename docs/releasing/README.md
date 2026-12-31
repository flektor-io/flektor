# Release checklist

Use this checklist with the repository's [release guide](../../RELEASE.md) and
[versioning policy](../reference/versioning-policy.md). The scope block below is checked against the
first-release package allowlist, native SDK inventory, CLI manifest, and first-party connector
catalog. Native Host packages include every released TypeScript target; plugin artifacts retain
their separate signed target catalog.

Use the [0.1.0 release guide](0.1.0-release-guide.md) for the first release. The workflow builds, signs, and
publishes the six supported targets and the connector catalog. The owner uploads the first version of the
npm and Cargo packages from the validated candidate. [Release modes and stages](release-stages.md)
explains the stages and how to resume an interrupted publication. The
[0.1.0 manual release runbook](0.1.0-manual-runbook.md) is the fallback without GitHub Actions, and the
detailed [connector signing procedure](manual-plugin-publication.md) is its appendix.

Run `python3 scripts/internal/check_first_release_scope.py --json` before freezing a candidate.
The checked scope below reconciles the registry allowlist, native inventory and plugin catalog.
For a per-artifact view, use `python3 scripts/internal/check_first_release_scope.py --availability-json`;
its scope labels are planned selections, and availability remains unknown until a
[receipt](#publication-receipts) records it. The generated
[release availability](../reference/release-availability.md) page shows the same data per target.
The same six targets apply to CLI, Host and npm runtimes. Intel macOS and Windows ARM64
remain outside local support. Each target needs an independent Bun consumer check first
and a separate Node.js check. A mixed build counts for neither standalone installation.

The 199 public items comprise six Cargo packages, seven npm packages, six CLI and six Host archives, 87
connector packages and 87 connector SBOMs. Inventory signatures, registry metadata
are separate. Cargo source checks, size limits and
internal SBOMs apply to the six crates. Cargo needs the complete reviewed set of owners and public
read-back evidence.

<!-- BEGIN FIRST RELEASE SCOPE -->
```json
{
  "sdkPackages": [
    "@flektor-io/cli",
    "@flektor-io/cli-darwin-arm64",
    "@flektor-io/cli-linux-arm64-gnu",
    "@flektor-io/cli-linux-arm64-musl",
    "@flektor-io/cli-linux-x64-gnu",
    "@flektor-io/cli-linux-x64-musl",
    "@flektor-io/cli-win32-x64-msvc",
    "@flektor-io/runtime-darwin-arm64",
    "@flektor-io/runtime-linux-arm64-gnu",
    "@flektor-io/runtime-linux-arm64-musl",
    "@flektor-io/runtime-linux-x64-gnu",
    "@flektor-io/runtime-linux-x64-musl",
    "@flektor-io/runtime-win32-x64-msvc",
    "@flektor-io/sdk",
    "flektor-cli",
    "flektor-connector-decision-table",
    "flektor-connector-http",
    "flektor-connector-http-provider",
    "flektor-connector-s3",
    "flektor-connector-s3-provider",
    "flektor-contracts",
    "flektor-core",
    "flektor-host",
    "flektor-infrastructure-identity-oidc",
    "flektor-plugin-sdk",
    "flektor-runtime",
    "flektor-sdk"
  ],
  "runtimeTargets": [
    "aarch64-apple-darwin",
    "aarch64-unknown-linux-gnu",
    "aarch64-unknown-linux-musl",
    "x86_64-pc-windows-msvc",
    "x86_64-unknown-linux-gnu",
    "x86_64-unknown-linux-musl"
  ],
  "cli": ["flektorctl"],
  "consumers": ["bun", "node"],
  "variantCounts": {
    "aarch64-apple-darwin": 14,
    "aarch64-unknown-linux-gnu": 15,
    "aarch64-unknown-linux-musl": 15,
    "x86_64-pc-windows-msvc": 13,
    "x86_64-unknown-linux-gnu": 15,
    "x86_64-unknown-linux-musl": 15
  },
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

## Publication receipts

A receipt records what was observed for a release. Add one JSON file per release step to
`docs/releasing/receipts/`, regenerate the page with
`./scripts/sync_generated.sh --write --only references`, and never edit an older receipt.

```json
{
  "schemaVersion": 1,
  "candidate": "0.1.0",
  "revision": "<full commit SHA>",
  "artifacts": [
    {
      "kind": "cli",
      "name": "flektorctl",
      "target": "x86_64-unknown-linux-gnu",
      "version": "0.1.0",
      "state": "published",
      "digest": "sha256:<64 hexadecimal digits>",
      "evidence": "<where the observation is recorded>",
      "consumerCheck": "<where the clean consumer check is recorded>"
    }
  ]
}
```

The states are `built`, `validated`, `published`, and `withdrawn`; the latest one wins. The check
rejects a receipt when the artifact is outside the scope, its version differs from the source, its
digest changes, a deferred product is reported as published, a publication has no consumer
check, or the TypeScript SDK is published before one of its runtime packages. Publish the runtime
packages first. Add `--artifacts <directory>` to compare the digests with the candidate archives.

A receipt states what a person or a job observed. The check does not query a registry.

A connector may ship with its own version and receipt. Its catalog ranges decide whether a Host
accepts it: `engineCompatibility` and `abiCompatibility` are compared with the contract version of
the CLI or Host, now `1.0.0`, and not with the package version.

## Prepare and validate

1. Confirm registry access and follow the first-release [guide](0.1.0-release-guide.md).
2. Set package versions with `python3 scripts/internal/release_version.py --set X.Y.Z`. The command also
   moves the npm runtime pins, the native Host inventory, and the connector catalog. Refresh the Cargo and
   Bun lockfiles afterwards.
3. Write the summary in `docs/releasing/notes/X.Y.Z.md`. Generate release notes and the changelog with `scripts/internal/release_notes.py` and
   `./scripts/check.sh changelog --release X.Y.Z`.
4. Build the complete artifact set and verify it with
   `python3 scripts/internal/artifact_sizes.py --profile release --check`.
5. Run `./scripts/check.sh`, `./scripts/check.sh security-static`, and the API, contract,
   generated-file, dependency, and MSRV checks.
6. Build the native Rust profiles and test clean TypeScript consumers on the six first-release targets.

The first npm upload uses the owner's 2FA, so those versions have no GitHub Actions provenance. The workflow
signs the connector index and the release inventory.

Include the current Core, Extended, and Incubating support statement in the release notes and verify
that its labels match `contracts/1.0.0/sdk-capability-matrix.json` and
`contracts/1.0.0/connector-status.json`. Remove the transitional unprefixed Rust aliases for
Incubating features before the first registry publication; retain the deprecated `graph` alias only
under its separate SDK-07 removal schedule. Do not describe an Incubating entry as a supported
integration merely because its source is present in the workspace.

## Publish

The release also publishes `flektor-cli`, its six support crates and the `@flektor-io/cli` npm
packages. The support crates are `flektor-connector-http`, `flektor-connector-s3`,
`flektor-connector-decision-table`, `flektor-infrastructure-identity-oidc`,
`flektor-connector-http-provider` and `flektor-connector-s3-provider`. They exist for the CLI and
the Host.

Trusted Publishing cannot create a package. Before the first release that contains a new crate or
npm package, its owner has to publish it once by hand and then configure the trusted publisher of
this workflow, as for the earlier packages.

Follow the [0.1.0 release guide](0.1.0-release-guide.md). For later versions, follow the
[workflow runbook](1.0-manual-runbook.md).

Review the npm package, checksums, provenance, SBOMs, signed connector metadata, release assets,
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
   update the SDK version pins and quickstart examples, and build the six universal native Host
   archives for the TypeScript targets in the new tag, mapping each to three logical profiles.
   Validate checksums, signatures, provenance, SBOMs, clean consumers, the active owner-approved SDK
   tarball ceiling, registry acceptance, and offline startup from the installed optional runtime
   package before publication.
5. Publish in the order in the runbook: make the validated runtime release assets public, publish
   the exact runtime npm packages declared for that release, then publish `@flektor-io/sdk`. The host-free Kernel API ships
   from the SDK's `/kernel` subpath; its separate
   workspace implementation package remains private and is not a release subject. Publish the Cargo
   packages in the order in the runbook. Verify the npm checksum and the final signed inventory. If any immutable subject
   differs, stop and use another patch version.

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
