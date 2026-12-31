# RFC 0027 — Typed workflow journeys and public imports

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0013](0013-host-composition.md), [RFC 0014](0014-session-lifecycle.md), [RFC 0015](0015-control-recovery.md), [RFC 0016](0016-artifact-integrity.md), [RFC 0017](0017-kernel-parity.md), [RFC 0023](0023-admin-parity.md), [RFC 0026](0026-diagnostics.md)

## Evidence and ownership

Rust defaults to authoring and full expands Core. TS exposes nine entry points including optional
NestJS. Raw JSON event and result types do not connect a registered workflow to its business
payload. The earlier external smoke relied on workspace dependencies for some integrations, masking
public import gaps.

- [sdk/rust/src/lib.rs](../../sdk/rust/src/lib.rs)
- [sdk/rust/Cargo.toml](../../sdk/rust/Cargo.toml)
- [sdk/typescript/packages/sdk/package.json](../../sdk/typescript/packages/sdk/package.json)
- [sdk/typescript/packages/sdk/src/session.ts](../../sdk/typescript/packages/sdk/src/session.ts)
- [scripts/conformance/consumers](../../scripts/conformance/consumers)
- [examples/quickstart](../../examples/quickstart)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Add wrappers over existing registration. A parallel execution engine would diverge from raw semantics. Encode input once and decode successful output once.

[rust api](0.2.0/contracts/rust-api.md) · [typescript api](0.2.0/contracts/typescript-api.md) · [rust](0.2.0/examples/rust/README.md) · [typescript](0.2.0/examples/typescript/README.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Keep the four-name BundledConnectorName type. Add the separate FirstPartyConnectorName union and installed SQL consumer in 30F.

## Required behavior

Use session-bound typed handles, normalize legacy completed only on typed success and prohibit detached result decoding. Add an opt-in registered workflow wrapper with input and output codecs, preserving raw entry points.
In Rust use explicit serde bounds and validate at the boundary. In TS infer generics from codecs,
validate untrusted data and support narrowing on terminal status. Preserve the registered selector,
project, environment and version pin. Never deserialize a failure as a successful business result.
Require no new validation library for callers with existing codecs.

Build the same order example from empty Rust and TS projects. Show authoring only, host-free kernel,
stateless local session, durable PostgreSQL restart, remote client, built-in adapter and a custom
adapter. Show registration, handle lookup, typed error recovery, explicit cancellation, finally or
close and current-view versus historical data. State feature flags and entry points beside each
snippet. Use a public dependency list and identify extension cases that need the plugin SDK.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const order = await app.registerTyped(graph, { input: orderCodec, output: quoteCodec })
const result = await order.run({ orderId: 42 })
if (result.status === "succeeded") useQuote(result.output)
// @ts-expect-error wrong business payload
await order.run({ orderId: false })
```

Rust consumer sketch with fixture values and proposed helpers

```text
let orders = session.register_typed::<Order, Quote>(workflow).await?;
let outcome = orders.run(Order { order_id: 42 }).await?;
let quote: Quote = outcome.require_success()?;
```

## Implementation changes

### PR 27A

[Implementation and regression case](0.2.0/pull-requests/27A.md)

After 13C,14B,15C,16C,17C,23B,26B. Branch suggestion — `feat/020-developer-experience-a`.

Implement additive typed wrappers and codec diagnostics. Compile valid examples and negative type
fixtures in both languages. Round trip nullable, decimal, large integer and malformed outputs.

### PR 27B

[Implementation and regression case](0.2.0/pull-requests/27B.md)

After 27A. Branch suggestion — `feat/020-developer-experience-b`.

Ship mirrored examples and an imports-by-task guide. Test default and minimal feature sets, NestJS
with and without peers, ESM and CommonJS, custom resources and async shutdown.

## Acceptance and rollback

Check that root imports do not pull optional integrations or start the Host. Compare outputs and
error paths across SDKs and rerun from the installed packages. Keep existing JSON examples compiling
if users remove the wrappers.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-sdk --features testing --test order_fulfillment_example
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
