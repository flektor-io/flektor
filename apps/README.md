# Applications

Binaries, local operations and test harnesses that compose the lower layers.

## Owns

- [`cli`](cli/README.md): `flektorctl`, the native server and the SDK gateway.
- [`loopback`](loopback/README.md): the native service, engine host and local bridge.
- [`process-launcher`](process-launcher): the thin launcher for the managed process Host.
- [`component-runner`](component-runner): the managed Wasmtime process for verified components.
- [`playground`](playground): cross-layer scenarios.
- [`benchmarks`](benchmarks/README.md): measurements.
- [`tests`](tests): cluster and Loom test harnesses.

## Depends on

Lower layers, and the SDK where an application intentionally demonstrates it.

## Does not own

Reusable engine rules or connector contracts.
