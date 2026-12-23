# Infrastructure

## Owns

Concrete storage, secret, audit, and telemetry implementations of engine ports.

Current packages are `storage/postgres`, `control/redis`, `objects/s3`, `queue/kafka`, `secrets/env`,
`secrets/file`, `secrets/vault`, `identity/oidc`, `audit`, and `telemetry`. PostgreSQL is the only
durable execution-storage backend supported by Flektor 0.1.0. Each package is private and is embedded
into the Rust SDK only through its explicit feature or Host composition.

Packages with multiple implementations use category then implementation directories, such as
`storage/postgres`, `control/redis`, `objects/s3`, and `secrets/file`. `audit` and `telemetry` remain
flat until either area has a second implementation.

## Depends on

The port contracts and lower-level domain types they implement. Audit also uses the neutral plugin
contract and shared Host capability binding.

## Does not own

Domain rules or transport protocols.
