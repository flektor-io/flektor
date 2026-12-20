# Transport protocol sources

## Owns

Private protobuf sources consumed by `flektor-host`.

## Depends on

Versioned engine contracts under `contracts/1.0.0/proto` and Host protocol build generation.

## Does not own

Generated bindings, Host service implementations, or public SDK protocol composition.

This directory contains the private protobuf sources consumed by `flektor-host`. The Host package
owns generated bindings, authenticated engine and worker RPCs, Connect JSON services, and remote
port bridges under `hosting/src/transport_impl/`. The service process entry point lives in
`apps/loopback/src/bin`.

The Host [`build.rs`](../hosting/build.rs) compiles the versioned engine and execution contracts from
[`contracts/1.0.0/proto`](../contracts/1.0.0/proto), plus these private transport definitions.
Generated Rust is written under Cargo's `OUT_DIR`; do not edit it directly. Regeneration inputs and
commands are listed in [`scripts/README.md`](../scripts/README.md).

Preserve protobuf package and service names, field numbers and meanings, negotiation versions and
contract digests, operation classifications, error/status mappings, request-size limits, stream
credits and ordering, trace and identity metadata, and cancellation behavior. A non-loopback
listener must not be served without an authenticator. Changes to versioned protobufs require the
cross-language checks in the scripts guide and SDK guide.

Focused protocol tests live in the Host and SDK test trees. Run them with the owning package, for
example `cargo test -p flektor-host --features protocol --test tenant_admin`.

## Local debugging with flektor-api

The supported cross-repository development topology runs `flektor-engine-host` in a native Rust
debugger and consumes it from locally running `flektor-api` processes. The TypeScript SDK is built
from this checkout and watched with source maps enabled.

From the sibling `flektor-api` checkout, prepare the shared debug identity before starting the
engine:

```sh
node scripts/debug/prepare.mjs
```

Start `flektor-engine-host` with RustRover's `Debug flektor-engine-host` configuration or Cursor's
CodeLLDB configuration. It listens on `127.0.0.1:50053`, connects to Storage Service at
`127.0.0.1:50052`, and calls the workflow port bridge at `127.0.0.1:9091`.

Start the SDK watcher from the Flektor repository root:

```sh
bun scripts/debug-watch-sdk.ts
```

The watcher uses the workspace dependency graph and rebuilds the packages consumed by
`@flektor-io/sdk`. The Rust engine and TypeScript SDK are separate debugger targets.

## Related documentation

- [Repository architecture](../ARCHITECTURE.md)
- [Compatibility](../docs/features/24-versioning-compatibility-and-contracts.md)
- [Protocol feature](../docs/features/19-protocols-and-communication.md)
- [Core engine](../engine/README.md)
- [Host support](../hosting/README.md)
