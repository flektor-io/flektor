# Shared support crates

## Owns

`sqlx-postgres` provides the PostgreSQL-only SQLx facade used by storage and Host packages. Its
feature set exposes PostgreSQL functionality without enabling other durable backends. The crate is
private and is assembled into the Rust SDK as an internal module.

## Depends on

The SQLx core and PostgreSQL client crates only.

## Does not own

Workflow behavior, provider policy, connection configuration, or database schema migrations.
