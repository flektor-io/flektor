# Loopback Host and Core bridge

Private composition root for the local Host (`flektor-app-loopback`, `publish = false`) and the
source of the in-process **Core bridge** (`flektor.core-bridge`, ABI 2) that the TypeScript SDK loads
for `Flektor.create`.

| Path | Purpose |
| --- | --- |
| `src/ffi.rs` | C ABI exports, buffer ownership, opaque host handle, panic containment, bounded stop. |
| `src/lib.rs` | Host composition (`build_control`), startup/cancellation registry, `bridge_info`. |
| `src/config.rs` | `HostOptions` envelope validation and translation into Rust Host configuration. |
| `include/flektor_loopback_host.h` | Canonical C header (hand-maintained). |
| `tests/bridge_lifecycle.rs` | Real-Host lifecycle tests through safe Rust wrappers around the exported C ABI. |

The doc-hidden `BridgeSession` and `BridgeInfo` wrappers call the same exports used by native SDK
loaders and own each output buffer and host handle through RAII. They are Rust test support, not a
second bridge or a change to ABI v2. Pointer-invalid cases remain in `src/ffi.rs`, where the unsafe
boundary is owned. The Host uses an authenticated `127.0.0.1` socket; synchronous `start` and `stop`
are called outside SDK event loops.

The ABI contract, ownership and threading rules, error codes, distribution matrix, technology
decision, and measurements are in
[`docs/features/33-native-core-bridge.md`](../../docs/features/33-native-core-bridge.md).
Startup cancellation is coalesced to one watch value per registered ID. The bridge accepts at most
four active or starting Hosts per process; excess starts return the existing invalid-argument
status without blocking, and stopping or cancelling a Host releases its slot. Resource policy and
the remaining limits are in the [resource policy](../../docs/features/28-limitations-and-absent-capabilities.md#resource-and-backlog-policy).
Build `graph` or `graph-code` with:

```sh
cargo build -p flektor-app-loopback --lib --no-default-features --features graph-code --release --target <triple>
```

The native SDK package task stages the Code-capable `runtime` bridge with
`scripts/release/package_native_hosts.py`. This release profile includes the plugin host and manager so a
prepared component project can verify and activate target-specific native sidecars; package
resolution and download remain in `flektorctl components prepare`. The Code C ABI was removed before
1.0; this package owns the separate Core lifecycle bridge. The `conformance` profile is reserved for
test and CI hosts.
