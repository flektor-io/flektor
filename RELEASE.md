# Release and publication

For **0.1.0**, follow the [manual runbook](docs/releasing/0.1.0-manual-runbook.md) and the
[checked first-release scope](docs/releasing/README.md). Later versions use the workflow described below.
[Release modes and stages](docs/releasing/release-stages.md) compares both and explains how to resume.
Only the TypeScript SDK and six runtime packages are selected for registry publication.
Bun is the primary TypeScript consumer. Test Node.js independently. Rust archives remain
internal validation inputs until the Cargo channel is explicitly approved.

This guide describes the supported release products and the guarded publication workflow. The
release owner must review the generated inventory and complete the manual steps before publishing.
The [versioning policy](docs/reference/versioning-policy.md) defines the compatibility rules for published
artifacts.

If the first crates.io and npm versions must be uploaded outside the registry publishing jobs, use
the [manual first-publication guide](docs/releasing/1.0-manual-registry-publication.md). It covers
the Rust and TypeScript SDK packages only; it does not replace the complete signed release process
below.

## Products

| Product | Artifact | Version source |
| --- | --- | --- |
| Rust SDK | `flektor-sdk` | Root Cargo workspace package version |
| Plugin SDK | `flektor-plugin-sdk` | `plugins/api/Cargo.toml` |
| TypeScript SDK | `@flektor-io/sdk` | `sdk/typescript/packages/sdk/package.json` |
| CLI | `flektorctl` | `apps/cli/Cargo.toml` |
| Native Host | Signed runtime archives | `sdk/metadata/inventory/native-host-support.json` |
| Connector providers | Signed package archives | `plugins/manager/publication-catalog.json` |

The first-party connector catalog and its contracts are in `contracts/1.0.0/` and
`plugins/manager/publication-catalog.json`. The SDK and Host target inventory is declared once and
validated by the packaging checks.

## Validate and publish

The workflow in `.github/workflows/release.yml` runs only by manual dispatch against an existing
tag. It has two stages:

1. `VALIDATE` builds the release artifacts, runs their checks, verifies sizes, and creates signed
   inventory evidence. It does not publish packages or make a GitHub Release public.
2. `PUBLISH` requires the successful validation run ID for the same tag commit. It reuses that run's
   artifacts, verifies the inventory, publishes registry packages, deploys the signed connector
   index, then makes the GitHub Release public.

Validation artifacts expire after 14 days. Re-run `VALIDATE` if that window expires. Registry
versions are immutable: a retry verifies an existing version's contents and stops if they differ.
A partial publication may leave some registries updated while the GitHub Release remains a draft.

The release requires trusted publishing for crates.io and npm, protected GitHub environments, and
the production signing key and trust root for the connector index. Store credentials in GitHub
Environments. Never commit keys or tokens or print them in logs. See the [plugin registry
operations guide](docs/security/plugin-registry-operations.md) and [supply-chain guide](docs/security/supply-chain.md).

## Release evidence

Record the candidate commit, run identifiers, artifact checksums, and results. Verify clean
consumers from the exact packaged artifacts on the supported targets, including offline native
startup, integrity checks, and cleanup. For each provider claimed as supported, record
real-service results covering failures and cancellation. Record production trust roots, signing
and registry access, and license and security review for the products in scope. Keep a check
pending until its evidence is available. See the [release checklist](docs/releasing/README.md) for
the steps and the evidence required by each publication path.

## Before tagging

1. Confirm release ownership, registry access, protected environments, and required reviewers.
2. Update product versions with `python3 scripts/internal/release_version.py --set X.Y.Z` and
   review its changes. The Plugin SDK can be versioned separately with
   `--set-product flektor-plugin-sdk X.Y.Z`.
3. Generate the changelog section with `./scripts/check.sh changelog --release X.Y.Z`.
4. Run `./scripts/check.sh` and the specialized `api`, `semver`, `contracts`, `generated`,
   `dependencies`, `msrv`, and `docs` suites.
5. Confirm `scripts/config/size-budgets.json` has an active limit for each release artifact and run
   `python3 scripts/internal/artifact_sizes.py --profile release --check` against the complete
   target inventory.
6. Validate local Rust and TypeScript packages using the commands in the
   [release checklist](docs/releasing/README.md).

The release workflow builds and packages the products, verifies checksums and software bills of
materials, and attaches provenance evidence. A local validation pass does not replace the hosted
workflow or owner approval.
