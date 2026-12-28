# API compatibility data

Reviewed baselines that the compatibility checks compare against. See [feature 24](../docs/features/24-versioning-compatibility-and-contracts.md) for the policy.

## Owns

- `public-api/<crate>/`: public Rust API snapshots of the six published crates, one per feature profile. Checked by `./scripts/check.sh api`; after an intended change, regenerate with `./scripts/sync_generated.sh --write --only api` and review the diff.
- `compatibility-baseline.json`: the release phase and the commit or tag used as the source and protobuf baseline, read by `./scripts/check.sh proto-breaking` and `semver`.
- `semver-baseline.txt`: the initial baseline tag.

## Depends on

The published crates and the API check scripts in `scripts/internal/`.

## Does not own

Implementation source or the versioned contract definitions under [`contracts/`](../contracts/README.md).
