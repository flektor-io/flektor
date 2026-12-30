# Release modes and stages

A release uses one mode and one frozen candidate. This page says which procedure applies, what each
stage needs, and what can be resumed safely.

## Choose the mode

| Mode | Use it for | Procedure |
| --- | --- | --- |
| `workflow` | Version 0.1.0 and later releases | [0.1.0 release guide](0.1.0-release-guide.md), then the [workflow runbook](1.0-manual-runbook.md) |
| `manual` | A release while GitHub Actions is not available | [0.1.0 manual runbook](0.1.0-manual-runbook.md) |

Do not mix them. A candidate frozen in one mode is a different candidate from the other mode.

## The stages in both modes

| Stage | Manual mode | Workflow mode | Finished when |
| --- | --- | --- | --- |
| Prepare | Runbook sections 1 to 8: checks, tag, builds, packages, signatures | `VALIDATE` builds and packages | The artifacts are bound to the tag commit |
| Validate | Consumer checks of section 6 and the signature check of section 8 | `VALIDATE` checks, consumer smokes, and an ephemeral signature | Evidence is recorded for this candidate |
| Approve | The release owner records the decision | The protected environments and the `PUBLISH` confirmation | The approval names this candidate |
| Publish | Sections 9 and 10: draft, runtimes, then the SDK | `PUBLISH` jobs | The registry returns every package with the same contents |
| Verify | Section 10, downloads without credentials | `verify-published-artifacts` | Public files match the candidate |
| Announce | Section 10 makes the draft public | `finalize-release` | The GitHub Release is public |

GitHub Actions runs platform consumer smokes during `VALIDATE` and requires them before recording
the validation proof. `PUBLISH` verifies that proof and its candidate inventory before using the
staged packages. Registry read-back verifies the publicly published packages. The release build
runs the macOS CLI and native Host in one builder with a shared Cargo target. Dependency auditing
and notice generation run in parallel with the builds.

The checks are shared. Both modes use the same scripts for the scope, sizes, notices, bills of
materials, connector signatures, and the [npm comparison](#resume-an-interrupted-publication).

## Check that you can start

Before the first command of a runbook, run:

```sh
python3.15 scripts/internal/release_prepare.py --tag v0.1.0
```

It checks the source, the disk, the tools, and the version, scope, baseline, changelog, and trust gates.
It prints each failure with its reason, the targets to build, and the next command. It changes nothing
and reads no credential. Add `--json` for a machine-readable summary.

## Track a manual candidate

`scripts/internal/release_state.py` keeps the candidate and its stages in a directory outside Git. It
**never publishes**: it reads local files and asks the registry what exists.

After section 8 of the runbook, freeze the signed asset directory:

```sh
STATE=target/release-state/v0.1.0
python3.15 scripts/internal/release_state.py freeze \
  --tag "$TAG" --mode manual --artifacts "$ASSET_ROOT" --state "$STATE"
```

The checkout must be clean and at the tag. The plan records the commit, the lockfiles, the target and
connector catalogs, the Rust toolchain, and the digest of every file. It is valid for 14 days, like the
workflow evidence.

Record each finished stage with a reference to its evidence. A stage is refused while an earlier one is
missing:

```sh
python3.15 scripts/internal/release_state.py record validate \
  --evidence "<consumer check record>" --artifacts "$ASSET_ROOT" --state "$STATE"
python3.15 scripts/internal/release_state.py record approve \
  --evidence "<owner decision>" --artifacts "$ASSET_ROOT" --state "$STATE"
python3.15 scripts/internal/release_state.py status --artifacts "$ASSET_ROOT" --state "$STATE"
```

Evidence text is stored as written. Do not put credentials or private paths in it.

## Resume an interrupted publication

Ask the registry before the first upload and after each interruption:

```sh
python3.15 scripts/internal/release_state.py reconcile-npm \
  --artifacts "$ASSET_ROOT" --state "$STATE"
```

| The registry | Result |
| --- | --- |
| Has the version with the same contents | The package is done. Do not upload it again. |
| Does not have the version | The package is listed as pending, runtimes before the SDK |
| Has the version with other contents | The release stops. Prepare a new patch version. |
| Does not answer, or answers with an error | The state is unknown and nothing is recorded. Try again later. |

A candidate that contains `.crate` files also needs the Cargo index:

```sh
python3.15 scripts/internal/release_state.py reconcile-cargo \
  --artifacts "$ASSET_ROOT" --state "$STATE"
```

It compares the SHA-256 of each archive with the index, in dependency order: `flektor-plugin-sdk`,
`flektor-contracts`, `flektor-core`, `flektor-runtime`, `flektor-host`, `flektor-sdk`. A crate that the index
does not show yet stays pending, so wait before you upload its dependents. Other contents, a yanked version,
or an index that does not answer stop the command.

`publish` becomes done only when all packages of both registries match. The plan identity does not change
between attempts.

## What stops a candidate

| Situation | Result |
| --- | --- |
| A file is missing, added, or changed | Every command refuses the candidate |
| The evidence is older than 14 days | It cannot be approved, and pending packages cannot be reported as ready. Validate a new candidate. |
| The tag points to another commit | Freeze needs a new state directory |
| Another coordinator is running | The second one stops on `coordinator.lock` |

## Steps that stay manual

- Starting the builds on each machine and moving their outputs.
- Every signature. The private keys stay outside the repository.
- The approval, the npm upload with two-factor authentication, and the GitHub Release.
- Checking the public downloads from a session without credentials.

## If the release owner is not available

One person holds the npm account, the signing key, and the approval. That is a continuity risk: nobody
else can finish or withdraw a release. Reduce it before the first publication:

1. Name a second person with npm publishing rights and their own two-factor device.
2. Issue that person a separate delegated signing key, following the
   [registry operations guide](../security/plugin-registry-operations.md). Never copy a private key.
3. Keep the state directory and the signed assets in a second place that both can read.

The owner has to choose that person. This page does not grant access.
