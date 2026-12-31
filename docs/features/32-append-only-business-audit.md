<a id="auditoría-de-negocio-append-only"></a>
# Append-only business audit

<a id="resumen"></a>
## Summary

Business audit records immutable facts with idempotency and tenant-scoped reads. It is an optional
capability. It is not part of execution journal/replay and does not turn an append plus provider
effect into a distributed transaction. Without explicit composition, the Host installs neither an
audit provider nor a sink.

The `flektor.audit.append.v1` and `flektor.audit.query.v1` descriptors declare `awaitsExternal`.
When the configured audit adapter waits on a durable store, the worker releases its executor slot
for that provider call.

Business audit is separate from the Host-owned stateless execution lifecycle records described in
[feature 22](22-observability-and-debugging.md#stateless-execution-audit). Execution audit records
begin and completion status for result delivery; it does not replace explicit business events,
business audit queries, or their retention policy.

<a id="contrato-y-api-rust"></a>
## Contract and Rust API

Neutral types and ports are exposed through `flektor_sdk::audit`: `AuditEventInput`, `AuditStorePort`,
`AuditReadAuthorizationPort`, receipts, filters, pages, and errors. Canonical request/response
schemas and descriptors for `flektor.audit.append.v1` and `flektor.audit.query.v1` live in
`contracts/1.0.0/` and are included in the generated bundle digest. Host adapters that bind these
capabilities derive tenant, actor, execution, and node from the authenticated context; a workflow
field cannot replace them.

Input validation checks sizes and dates, canonicalizes JSON before computing SHA-256, and validates
`attributes` against the producer's schema allowlist. It rejects undeclared fields, unsupported
schema extensions, and sensitive attributes marked by the schema. Fields are not silently redacted;
the producer must omit them. Canonical event JSON is limited to 64 KiB, and `attributes` supports up
to 128 fields with maximum depth 8.

The idempotency key is `(tenant_id, producer_id, event_key)`. The same key and content return the
persisted receipt; different content returns `AUDIT_EVENT_CONFLICT`. The Host assigns an opaque ID
and an increasing sequence within the tenant. A consumer-supplied durable adapter must commit the
event, idempotency index, and sequence atomically. Reopening that adapter must preserve receipts and
cursors when the same MAC key is retained. The Host ships a PostgreSQL adapter with these
guarantees.

Queries accept a resource, execution reference, bounded type list, and occurrence range
`[from, until)`. Results are ordered by sequence and paged over a high-water snapshot. The canonical
cursor includes the tenant, filter digest, page size, and sequence bounds, protected by HMAC-SHA-256;
the Host key must be at least 32 bytes and survive restarts. Changing the tenant, filter, or page
size, modifying the cursor, or rotating the key produces `AUDIT_CURSOR_INVALID`. A tenant with no
events receives an empty page. `AuditQueryCapability` requires an explicit implementation of the
read-authorization port.

External reads expose `POST /audit/v1/events/query` through
`flektor_sdk::audit::audit_query_router`, with the `protocol` and `host-support` features enabled.
The consumer composes `AuditExternalQueryService` with a bearer-token resolver, an authorization
port, and the same `AuditStorePort`; the query tenant always comes from the authenticated principal.
The route is independent of `ControlService`, and the consumer chooses where to mount it. Missing
or invalid credentials receive `401`, a principal without permission receives `403`, and storage or
authorization-unavailable errors receive `503`. The endpoint limits the body to 16 KiB and does not
echo the token or invalid payload in errors.

Workflows declare audit capabilities in `CodeWorkflowManifest.capabilities` or the corresponding
Graph operator descriptor. During validation/registration, the Host compares those declarations
with registered bindings. A declaration without a provider fails with `CAPABILITY_UNAVAILABLE`
before execution admission; workflows that do not require audit do not depend on this adapter.

<a id="durabilidad-y-composicion"></a>
<a id="durabilidad-y-composición"></a>
## Durability and composition

The `businessAudit` section of the Host options selects the PostgreSQL adapter. It needs the
`audit` module of the durable storage, which `HostStorage::migrate` installs:

```ts
businessAudit: {
  backend: 'postgres',
  cursorKey: { type: 'secret_ref', ref: 'vault:audit/payments#cursorKey' },
  producers: [{
    producerId: 'payments',
    attributesSchema: {
      type: 'object',
      additionalProperties: false,
      properties: { total: { type: 'integer' } },
    },
  }],
  query: { enabled: true },
}
```

- `cursorKey` has at least 32 bytes, is stable across restarts, and is shared by every Host.
- Each `attributesSchema` is a closed object schema. A Host has one or more producers.
- Workflows use the `FLEKTOR.AUDIT.APPEND` and `FLEKTOR.AUDIT.QUERY` operators. The append input
  has the event fields, and `producerId` when the Host has more than one producer.
- Appends of one tenant are serialized on a counter row, so sequence order is commit order.
- Database triggers reject `UPDATE`, `DELETE`, and `TRUNCATE` of events and idempotency keys. The
  owner of the tables can remove the triggers, so give the Host a role that only has `INSERT` and
  `SELECT` on them, and migrate with a different role. Protection against a database administrator
  is out of scope.
- The store is `Durable` only with `synchronous_commit` at `on` or `remote_apply`, and the Host
  refuses to start otherwise.
- There is no retention or deletion policy yet. Decide one before production use.
- A query needs one concrete organization, project, and environment in the grants of the caller,
  and the role of a tenant operator or a host administrator. The permission is `audit.read`.
- `flektor-server` mounts `POST /audit/v1/events/query` when `query.enabled` is true.

`flektor_sdk::adapters::audit::InMemoryAuditStore` stays `Volatile`, only for tests and
development. Without the `businessAudit` section a Host has no audit provider.

Stateless mode purges execution state and provides no implicit audit history. To query facts after an
execution ends, retain them with an explicit durable adapter. A workflow records intent before the
external effect, retries each system with its own stable key, and records the result or uncertainty;
reconciliation resolves ambiguous outcomes. The append and external effect are not atomic.

<a id="fuentes-y-pruebas"></a>
## Sources and tests

- Contract, canonicalization, schema, and cursor: `engine/host-api/src/ports/audit.rs`.
- Opt-in volatile adapter: `engine/runtime/src/adapters/audit.rs`.
- Authenticated context, producer, and authorization: `hosting/src/business_audit/` and
  `engine/runtime/src/adapters/plugin/connector.rs`.
- Read API separate from ControlService: `hosting/src/transport_impl/audit_read.rs`; tests cover required bearer,
  authorization, typed errors, and rejection without echoing payloads.
- Reusable adapter test kit: `engine/runtime/src/adapters/conformance/audit.rs`, exercised by the in-memory
  adapter and by the PostgreSQL adapter.
- PostgreSQL store: `hosting/src/storage_postgres_implementation/business_audit.rs`.
- Schema, digest, and bundle validation: `scripts/internal/generate_contract_bundle.py`,
  `scripts/internal/check_contract_ownership.py` y `scripts/tests/test_contract_bundle.py`.
