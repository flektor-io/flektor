# Architecture rules

Machine-readable form of the layout described in [ARCHITECTURE.md](../ARCHITECTURE.md). Run `./scripts/check.sh architecture` after changing a package, a path or a dependency between layers.

## Owns

- `layers.toml`: the source and package paths of each layer and the layers it may depend on.
- `crate-names.toml`: the canonical Cargo name of each workspace package.

## Depends on

The source tree and the Cargo dependency graph, which the checks compare against these files.

## Does not own

Runtime semantics or production code.
