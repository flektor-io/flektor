# RFC 0007: Business audit

- **Status:** Draft
- **Target:** 0.1.4
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Summary

Ship a durable PostgreSQL implementation of `AuditStorePort` and expose business audit in both SDKs.

## Current state

`infrastructure/audit` implements `AuditAppendCapability` and `AuditExternalQueryService`. The only
store is `InMemoryAuditStore`, which is volatile. The contract is in
[feature 32](../features/32-append-only-business-audit.md).

## Responsibilities

Record immutable business facts with idempotency, and serve tenant-scoped, paged reads. Audit is not
part of the journal or replay, and does not make an append and an external effect atomic.

## Store design

A new `audit` schema module:

| Table | Purpose |
| --- | --- |
| `flektor_audit_events` | Append-only events. Key `(tenant_id, sequence)` |
| `flektor_audit_keys` | Unique `(tenant_id, producer_id, event_key)`, content digest, receipt |
| `flektor_audit_sequences` | One counter row per tenant |

- One transaction locks the tenant counter, inserts the key, and inserts the event.
- The counter makes sequence order equal to commit order, which high-water paging needs. A database
  sequence does not guarantee that. It serializes appends per tenant, so benchmark it.
- Same key and digest returns the stored receipt. A different digest returns
  `AUDIT_EVENT_CONFLICT`.
- Indexes for resource, execution, type, and occurrence time.
- A trigger rejects `UPDATE`, `DELETE`, and `TRUNCATE`. The application role gets `INSERT` and
  `SELECT` on events, which needs a role separate from the migration owner.
- `durability` returns `Durable` only with `synchronous_commit` at `on` or `remote_apply`.

Protection against a database administrator is out of scope. An export to S3 with Object Lock is a
follow-up.

## Configuration

```ts
businessAudit: {
  backend: 'postgres',
  cursorKey: secretRef('vault:audit/payments#cursorKey'),
  producers: [{ producerId: 'payments', attributesSchema: { type: 'object' } }],
  query: { enabled: true },
}
```

`cursorKey` has at least 32 bytes, is stable across restarts, and is shared by all Hosts.

## SDK surface

- Workflows declare `flektor.audit.append.v1` and `flektor.audit.query.v1`.
- Operators and typed helpers in Rust and TypeScript for both.
- Query requires an `AuditReadAuthorizationPort`. The default maps the Host scope grants to a new
  read permission and denies otherwise.
- `flektor-server` mounts `POST /audit/v1/events/query` when `query.enabled` is true.

## Open questions

- Retention. The port defines none. Append-only and deletion rules need a decision before
  production use.
- One schema per deployment or a separate database.

## Testing

Idempotency and conflict under concurrency, paging while appending, cursor tamper and key change,
tenant isolation, forbidden mutations, restore, failover, and end to end from both SDKs.
