# Shared Code core

The private Code core provides runtime-neutral VM, envelope, primitive, and async-session
behavior used by the Rust SDK and its Wasm binding. Its Rust sources live in
`extensions/code/src/shared_core/`.

## Modules

- `core_vm` owns invocation phases, effect contexts, notification handles, progress, output
  extraction, and VM limits.
- `envelope` owns the versioned binary envelope, primitive descriptors, codecs, and compatibility
  fixtures.
- `abi` maps primitive and envelope operations into VM calls. It is an internal Rust module, not a
  C interface.
- `async_api` builds unary and flow-controlled stream sessions over the VM and maintains the
  durable stream log.

The primitive catalog is generated from `contracts/1.0.0/sdk-abi.json`; do not add a second
hand-written table in the Rust or TypeScript binding. The file remains because the Wasm binding
uses it.

## Invariants and performance

Preserve envelope version identifiers, primitive IDs and names, canonical field/tag ordering,
payload and journal limits, legal invocation phases, notification-handle identity, stream sequence
and credit behavior, deterministic replay, and output ownership. Envelope encode/decode, replay,
notification delivery, and stream polling are hot paths; avoid repeated serialization, eager payload
clones, new intermediate buffers, and unbounded logs.

## Validation

Run the focused Rust SDK tests and the Wasm binding check:

```sh
cargo test -p flektor-sdk --all-features --locked
cargo check -p flektor-sdk --no-default-features --features bindings \
  --target wasm32-unknown-unknown --profile release-size --locked
```

The Code C ABI was removed before 1.0. The separate Core lifecycle bridge is owned by
`apps/loopback`.
