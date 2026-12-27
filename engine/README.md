# Engine packages

## Owns

The canonical contracts, deterministic workflow planning and validation, and runtime execution
packages that implement Flektor's engine behavior.

## Depends on

The engine packages depend inward on the neutral Plugin SDK contracts and standard Rust
dependencies; they do not depend on connector implementations or application composition roots.

## Does not own

Product facade composition, external provider I/O, or process entry points; those belong to the SDK,
connectors, Host, and applications respectively.

The Rust packages under `engine/` own implementation and contracts; they are not facade crates.
A facade is useful when it deliberately curates a stable API or keeps a supported import path while
implementation moves. The old `flektor-domain`, `flektor-ports`, and other migration packages only
reexported owners, so their consumers were migrated and those packages were removed.

## Package owners

| Package | Source path | Owns |
| --- | --- | --- |
| [`flektor-contracts`](host-api/README.md) | `engine/host-api` | Canonical domain types, serialized errors, configuration, and integration ports. |
| `flektor-core` | `engine/core` | Expressions, workflow validation and planning, operator catalogs, extension contracts, and the host-free kernel API. |
| [`flektor-runtime`](runtime/README.md) | `engine/runtime` | Deterministic execution, persistence coordination, scheduling, queues, replay, admission, and runtime adapters. |

The public Rust package set has six owners: these three packages, `flektor-plugin-sdk`, `flektor-host`,
and `flektor-sdk`. The SDK composes and reexports the product surface. Rust `pub use` declarations
inside an owner are intentional when they shape that API; they do not make the owning package a
facade.

## Dependency direction

```text
flektor-runtime -> flektor-core -> flektor-contracts
flektor-runtime -> flektor-contracts + flektor-plugin-sdk
flektor-host -> flektor-runtime + flektor-core + flektor-contracts
flektor-sdk -> the product owners
```

Connectors and infrastructure implementations stay outside Core. Host owns transport, plugin
hosting and management, PostgreSQL, S3 archive integration, and in-process composition.

## Where changes belong

- Put canonical values, domain invariants, serialized errors, and port contracts in `flektor-contracts`.
- Put deterministic expressions, workflow validation, planning, and the host-free kernel in `flektor-core`.
- Put replay, scheduling, admission, durable coordination, and runtime adapters in `flektor-runtime`.
- Put Host lifecycle, transport, providers, and external I/O in `flektor-host` or its connector provider.
- Preserve public SDK routes in `flektor-sdk` only when they define the supported product API.

## Validation

```sh
cargo test -p flektor-contracts --lib --locked
cargo test -p flektor-core --lib --locked
cargo test -p flektor-runtime --lib --locked
```

See [repository architecture](../ARCHITECTURE.md), [compatibility](../docs/features/24-versioning-compatibility-and-contracts.md),
and [component development loops](../docs/development/component-loops.md).
