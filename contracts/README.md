# Versioned contracts

The language-neutral definitions that the engine, the SDKs and external consumers agree on.

## Owns

- [`1.0.0/`](1.0.0/README.md): schemas, protobufs, OpenAPI, profiles, catalogs and fixtures of the current version. Its contract map lists the canonical sources, the generated files and the regeneration commands.

Run `./scripts/check.sh contracts` after any change here, and do not edit generated files by hand.

## Depends on

The [compatibility policy](../docs/features/24-versioning-compatibility-and-contracts.md) and the owning protocol or SDK consumers.

## Does not own

Runtime implementations or connector-specific behavior.
