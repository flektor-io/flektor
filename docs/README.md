# Documentation

## Owns

Current user guides, feature references, operations guidance, and maintainer policy.

## Depends on

The implementation, versioned contracts, and generated API inventories. Documented behavior must
match those sources.

## Does not own

Generated contracts, API snapshots, or implementation requirements. Their source of truth remains
in the owning workspace crates and contract files.

Start with [Getting started](getting-started/README.md) to use Flektor or
[Development](development/README.md) to work on the repository. This directory contains current product
guides, operations, and policy. Contracts and generated API output are maintained from their source
files under `contracts/`, `api/`, and `scripts/`.

## Guides

- [Feature guide](features/README.md): behavior, limits, and implementation owners.
- [Task guides](guides/index.md): build workflows and connectors, debug executions, and operate a
  Host.
- [API reference](api/README.md): Rust and TypeScript public APIs.
- [CLI reference](reference/cli.md), [feature status](reference/status.md), and generated
  [SDK differences](reference/sdk-differences.md): command syntax and current connector and SDK
  capabilities.
- [Operations](operations/runbooks.md): recovery, retention, rollout, and telemetry.
- [Data handling](operations/data-handling.md): persistence, retention, redaction, and deletion behavior.
- [Security](security/plugin-trust-model.md) and [supply chain](security/supply-chain.md): trust, packaging,
  and verification.

## Maintainer references

- [Implementation RFCs](RFC/README.md): performance, durability, capacity, testing, concurrency,
  operations, development-loop, security and release work with a combined priority table.
- [Versioning](reference/versioning-policy.md): release versions and compatibility baselines.
- [Releasing](releasing/README.md): preparation and publication.
- [Development](development/README.md): toolchain and local checks.
- [Glossary](reference/glossary.md): shared product terms.
