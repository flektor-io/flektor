# SDK differences

This page is generated from `contracts/1.0.0/sdk-capability-matrix.json`.
It lists capabilities whose Rust and TypeScript support levels differ.

| Capability | Group | Ring | Rust | TypeScript |
| --- | --- | --- | --- | --- |
| `embedded-local-runtime` — EmbeddedLocal stateless runtime; PostgreSQL adapter internals | engine | core | Rust-only | not-applicable |
| `sdk-managed-loopback-host` — managed loopback Host process lifecycle through the private native ABI | host | core | not-applicable | required |
| `durable-semantics` — journal, replay, scheduling, fencing, durable activation authority | engine | core | Rust-only | not-applicable |
| `host-admission-drain` — direct in-process Rust Host admission pause, resume, and drain; remote administrative operations are listed separately | control | core | Rust-only | planned |
