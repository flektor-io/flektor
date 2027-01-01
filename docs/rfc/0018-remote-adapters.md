# RFC 0018 — Remote port streams, fallback and shutdown

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0013](0013-host-composition.md)

## Evidence and ownership

The TS proxy receives invoke and openStream but routes dynamic methods through invoke. Overlay
fallback depends on seeing an error before opened. The dispatcher can announce opened before a
provider actually opens. Only useDefault has special overlay handling. A previous best-effort sink
experiment observed no request at sampling time. That did not establish what happened on HTTP
failure. AdapterComposition.close covers two stores synchronously.

- [sdk/typescript/packages/sdk/src/host.ts](../../sdk/typescript/packages/sdk/src/host.ts)
- [sdk/typescript/packages/runtime/src/dispatcher.ts](../../sdk/typescript/packages/runtime/src/dispatcher.ts)
- [sdk/typescript/packages/runtime/src/adapter-composition.ts](../../sdk/typescript/packages/runtime/src/adapter-composition.ts)
- [sdk/rust/src/runtime/builder/auxiliary_ports.rs](../../sdk/rust/src/runtime/builder/auxiliary_ports.rs)
- [apps/loopback/src/lib.rs](../../apps/loopback/src/lib.rs)

The [dispatcher probe](evidence-0.2.0.md#reproducing-two-adapter-failures) observed opened
before the provider was called. OverlayPortBridge only substitutes a default on error before
opened. In 18A assert that the failing provider produces no opened frame, that the eligible
fallback opens once, and that a failure after an actual open never triggers substitution.

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Choose the transport before calling a provider. Speculative unary calls can duplicate effects. Use the current credit mechanism and one shutdown deadline across all owners.

[ports](0.2.0/inventories/ports.md) · [adapter composition](0.2.0/contracts/adapter-composition.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Remote adapters and connector sidecars have different admission paths. Never grant a sidecar an auxiliary fallback.

## Required behavior

Use the operation descriptor to choose unary versus stream and reject unknown names locally.
Validate against the port inventory rather than reclassifying a misspelling as complete persistence.
Send opened after acquiring an iterator and negotiating credits. Bound buffered items and bytes.
Cancel the provider on disconnect, deadline and consumer return. A failed open can fall back once
only for a declared replaceable auxiliary with an equivalent default. After open or an ambiguous
effect, return the original failure.

Define failHost as readiness failure for required providers, rejectAdmission as rejecting new
affected work with a retryable availability error, and useDefault as safe auxiliary substitution
only. Never downgrade a durable authority. Keep best-effort sinks explicitly separate with
dropped-event metrics. Track SDK-owned resources by identity, quiesce intake first, await
reverse-order close within the deadline and preserve the first failure. Caller-owned instances
require an explicit ownership choice.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const stream = bridge.openStream(request)
for await (const frame of stream) {
  if (frame.type === "error") throw frame.error
  if (frame.type === "opened") recordOpen()
}
await app.close() // waits for owned adapters exactly once
```

## Implementation changes

### PR 18A

[Implementation and regression case](0.2.0/pull-requests/18A.md)

After 13C. Branch suggestion — `feat/020-remote-adapters-a`.

Add a real loopback fixture with request counters, slow reader, first-frame error, partial reply and
cancellation. Verify both transports use the intended RPC and enforce credits.

### PR 18B

[Implementation and regression case](0.2.0/pull-requests/18B.md)

After 18A. Branch suggestion — `feat/020-remote-adapters-b`.

Implement the three failure policies, safe fallback and named-port validation. Exercise a required
port separately from observability sinks and expose health transitions.

### PR 18C

[Implementation and regression case](0.2.0/pull-requests/18C.md)

After 18B. Branch suggestion — `feat/020-remote-adapters-c`.

Implement resource ownership and awaited teardown for shared instances, partial startup and repeated
close. Compare Rust and TS teardown traces.

## Acceptance and rollback

Force failure before open, after open and after one item. Count invocations, fallbacks, releases and
final frames. Require no second delivery or open handles. Restore the previous transport behind an
explicit compatibility selector if required, never by silently falling back after progress.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cd sdk/typescript && bun test packages/runtime/src packages/sdk/src/host.test.ts
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
