# RFC 0016 — Public artifact access and exact reads

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0012](0012-compatibility.md)

## Evidence and ownership

The TS worker instantiates ArtifactOperations and the package exports its type. The session lacks
the public member. A one-byte response YQ== for a four-byte object produced [97,0,0,0] in the
current source. Rust extends the buffer by received bytes and advances by the requested count,
allowing truncation. Both readers default absent data to an empty string. The synthetic reply
demonstrates a client defect without implying S3 returned corrupt data.

- [sdk/typescript/packages/sdk/src/artifacts.ts](../../sdk/typescript/packages/sdk/src/artifacts.ts)
- [sdk/typescript/packages/sdk/src/session.ts](../../sdk/typescript/packages/sdk/src/session.ts)
- [sdk/typescript/packages/sdk/src/index.ts](../../sdk/typescript/packages/sdk/src/index.ts)
- [sdk/rust/src/client/artifacts.rs](../../sdk/rust/src/client/artifacts.rs)
- [sdk/rust/src/client/session.rs](../../sdk/rust/src/client/session.rs)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Fail incomplete whole reads. Padding fabricates data and an unconditional retry can mix object versions. Limit streaming to outstanding demand and release each chunk after delivery.

[error model](0.2.0/contracts/error-model.md) · [execution guarantees](0.2.0/contracts/execution-guarantees.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Expose a readonly artifacts family on managed and remote TS sessions using the scoped worker,
matching Rust artifacts(). Forward close, deadlines, cancellation and issuer scope. Update the
session inventory and verify a consumer without private imports. Check the service range contract
first. For whole reads require exact chunk length, strict valid base64, checked arithmetic, safe
integer counts, total size and the existing manifest integrity rules. Define zero-length reads
without a network request. Reject ranges beyond the declared size before allocating. Keep the 8 MiB
range limit and 1 MiB chunk boundary.

Return a structured invalid-response error with safe expected and received counts. Never return a
partial buffer as success. For large inputs provide bounded iteration with explicit cancellation.
Only retry reads of the same immutable version. On write failure cancel the upload once, release
resources and preserve the primary error. Verify pin and release across restart and bucket
configuration changes.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const bytes = await app.artifacts.read(ref)
expect(bytes.byteLength).toBe(ref.byteSize)
// Fixture returns one byte for a four-byte artifact.
await expect(app.artifacts.read(shortRef)).rejects.toMatchObject({ code: "ENGINE_INVALID_RESPONSE" })
```

Rust consumer sketch with fixture values and proposed helpers

```text
let bytes = session.artifacts().read(&reference).await?;
assert_eq!(bytes.len() as u64, reference.byte_size);
```

## Implementation changes

### PR 16A

[Implementation and regression case](0.2.0/pull-requests/16A.md)

After 12B. Branch suggestion — `feat/020-artifact-integrity-a`.

Expose the TS family and add Rust and TS package consumers covering absent storage, valid data,
scoped access and close.

### PR 16B

[Implementation and regression case](0.2.0/pull-requests/16B.md)

After 16A. Branch suggestion — `feat/020-artifact-integrity-b`.

Implement exact assembly in both clients. Share fixtures for missing, malformed, short, oversized
and final uneven chunks, zero size and arithmetic overflow.

### PR 16C

[Implementation and regression case](0.2.0/pull-requests/16C.md)

After 16B. Branch suggestion — `feat/020-artifact-integrity-c`.

Exercise multipart cancellation, streaming backpressure, manifests, retention pins and restart
against a disposable S3-compatible service and PostgreSQL.

## Acceptance and rollback

Test sizes 0, 1, 1 MiB minus one, exactly 1 MiB and plus one. Compare byte-for-byte with the
fixture. Verify missing and truncated responses never yield success. Keep existing stored manifests
readable during rollback.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-host --all-features --test s3_artifact_store
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
