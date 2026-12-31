# RFC 0013 — Typed Host composition and preflight

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0012](0012-compatibility.md)

## Evidence and ownership

HostAdapterSections groups nine configuration sections. Redis uses a non-exhaustive variant without
an external literal constructor. Vault and S3 already offer construction helpers. The merged code
places visibility alongside durability. Preserve this correction. Earlier branches added a required
Rust field and broke downstream compilation. TypeScript still admits PostgreSQL without connection.

- [sdk/rust/src/host/sections.rs](../../sdk/rust/src/host/sections.rs)
- [sdk/rust/src/host/config.rs](../../sdk/rust/src/host/config.rs)
- [sdk/rust/src/host/sections/coordination.rs](../../sdk/rust/src/host/sections/coordination.rs)
- [sdk/typescript/packages/sdk/src/adapter-sections.ts](../../sdk/typescript/packages/sdk/src/adapter-sections.ts)
- [sdk/typescript/packages/sdk/src/host-options-types.generated.ts](../../sdk/typescript/packages/sdk/src/host-options-types.generated.ts)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Use a generated strict companion and fallible Rust constructors. Tightening legacy wire inputs would break existing clients. Preflight runs once per composition and never retains resolved secrets.

[adapter composition](0.2.0/contracts/adapter-composition.md) · [rust api](0.2.0/contracts/rust-api.md) · [typescript api](0.2.0/contracts/typescript-api.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Preflight knows all 15 catalog names. Only four are built in. Verify external selection from prepared metadata before acquiring resources.

## Required behavior

Add Rust builders for PostgreSQL, Redis, Kafka queue and sources, identity and callers, HTTP routes,
audit and visibility scopes. Reuse Vault and S3 constructors. Require mandatory values as parameters
and take secret references. Keep optional fields behind setters, accept existing JSON and keep the
old Postgres literal compiling. Generate an additional strict TS union and a defineHostOptions
helper from the schema owner. Retain the permissive wire input for legacy consumers. Use negative
type tests for missing connection, stateless modules, and a queue without its consumer.

Apply the [constructor and preflight specification](0.2.0/contracts/host-api.md). Validate before opening sockets. Secrets and identity may run independently. Require durable storage
for coordination, queue, sources, objects, ingress, audit and visibility. Require matching modules
for promises and escrow, visibility, audit, artifact manifests and quarantined sources. Validate
scopes and unique names before acquiring resources. Return a stable validation code and safe field
path. Expose the chosen profile and unmet requirements without secret values. Initialize sinks
before intake and unwind successful steps in reverse on failure.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const options = defineHostOptions({
  durability: { backend: "postgres", connection: dbRef, modules: ["visibility"] },
  visibility: { cursorKey: cursorRef, scopes: [scope] }
})
// @ts-expect-error connection is mandatory in the strict helper
defineHostOptions({ durability: { backend: "postgres" } })
```

Rust consumer sketch with fixture values and proposed helpers

```text
let redis = HostCoordinationOptions::redis("rediss://cache.example", "orders")?;
let sections = HostAdapterSections::default().with_coordination(redis);
let storage = StorageOptions::default()
    .with_durability(postgres, worker, executions)
    .with_adapter_sections(sections);
let options = HostOptions::builder().storage(storage).build()?;
```

## Implementation changes

### PR 13A

[Implementation and regression case](0.2.0/pull-requests/13A.md)

After 12B. Branch suggestion — `feat/020-host-composition-a`.

Add Rust constructors, canonical validation and a standalone crate test with only public SDK
imports. Compile the unchanged old literal too.

### PR 13B

[Implementation and regression case](0.2.0/pull-requests/13B.md)

After 13A. Branch suggestion — `feat/020-host-composition-b`.

Generate strict TS options, validate dynamic inputs and compare diagnostics with Rust on the same
invalid and valid documents.

### PR 13C

[Implementation and regression case](0.2.0/pull-requests/13C.md)

After 13B. Branch suggestion — `feat/020-host-composition-c`.

Add a preflight API in both facades and failure injection at each acquisition. Assert that no
listener survives failed creation.

## Acceptance and rollback

Exercise the nine sections alone and in supported combinations. Reject duplicate authorities before
dialing. Test stateless, PostgreSQL minimal and standard, in-process and child process. Close twice.
Revert by removing helper usage while keeping serialized options readable.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-sdk --features testing,postgres --test host_composition
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
