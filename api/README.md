# API compatibility data

Reviewed baselines that the compatibility checks compare against. See [feature 24](../docs/features/24-versioning-compatibility-and-contracts.md) for the policy.

## Owns

- `public-api/<crate>/`: public Rust API snapshots of the six published crates, one per feature profile. Checked by `./scripts/check.sh api`; after an intended change, regenerate with `./scripts/sync_generated.sh --write --only api` and review the diff.
- `compatibility-baseline.json`: the release phase and the commit or tag used as the source and protobuf baseline, read by `./scripts/check.sh proto-breaking` and `semver`.
- `semver-baseline.txt`: the initial baseline tag.
- `release-baselines/0.1.3.json`: the provisional 0.1.3 source commit, Git tree, and SHA-256 inventory of API snapshots, feature and package manifests, TypeScript declarations, versioned contracts, and release inventories used to plan 0.2.0. The API check verifies its complete inventory and enforces additive Rust and TypeScript declarations, Rust feature/default preservation, npm export preservation, and retained release targets and artifacts. Regenerate it only with `python3 scripts/internal/release_candidate_baseline.py --write`.

The 0.1.3 source candidate is frozen while its publication is pending. Its registry artifact
hashes remain unavailable until a release receipt exists. Keep the active release baseline in
`compatibility-baseline.json` unchanged during that publication.

## Depends on

The published crates and the API check scripts in `scripts/internal/`.

## Does not own

Implementation source or the versioned contract definitions under [`contracts/`](../contracts/README.md).
