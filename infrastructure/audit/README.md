# Business audit adapter

This private infrastructure crate implements the business-audit ports from `engine/ports`.
`AuditAppendCapability` binds a producer to an attribute schema and accepts trusted tenant, actor,
execution, and node context from the Host. `AuditExternalQueryService` authenticates and authorizes
tenant-scoped reads before querying an explicitly supplied audit store.

The crate depends on `flektor-ports`, `flektor-plugin-api`, and `flektor-hosting`. Its in-memory
store dependency is test-only. PostgreSQL execution storage does not implicitly provide a business
audit store. No audit store is created by default, and the audit port does not define retention or
deletion behavior.

The SDK exposes audit contracts through `flektor_sdk::audit`; shared provider support remains owned
by `flektor-hosting-support`.

Focused validation:

```sh
./scripts/check.sh fast flektor-infrastructure-audit
cargo test -p flektor-infrastructure-audit --locked
```
