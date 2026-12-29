# Flektor Core

`flektor-core` is the package owner for deterministic expression evaluation, workflow authoring
validation, compilation and planning, built-in operators, extension contracts, and the host-free
kernel API. These modules contain the implementation; `engine/core` is not a forwarding facade.

Core depends on `flektor-contracts` and the neutral `flektor-plugin-sdk`. It does not depend on
connectors or infrastructure providers. Runtime execution belongs to `flektor-runtime`, and managed
Host composition belongs to `flektor-host`.

Run focused checks with:

```sh
./scripts/check.sh fast flektor-core
cargo test -p flektor-core --lib --locked <filter>
```

See [engine packages](../README.md), [repository architecture](../../ARCHITECTURE.md), and
[compatibility policy](../../docs/features/24-versioning-compatibility-and-contracts.md).
