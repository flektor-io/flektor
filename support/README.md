# Shared support

## Owns

PostgreSQL storage is owned by `flektor-host`. Its optional `postgres` feature uses the workspace
`sqlx-postgres` dependency for PostgreSQL functionality. The Host implementation is in
[`hosting/src/storage_postgres_implementation/`](../hosting/src/storage_postgres_implementation/).

## Depends on

The Host's PostgreSQL feature depends on SQLx core and PostgreSQL client crates.

## Does not own

This directory does not own workflow behavior, provider policy, or database schema migrations.
