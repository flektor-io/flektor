# Changelog

Release notes are generated from Conventional Commits. Published sections are verified against version tags; the untagged 0.1.0 section is a release candidate.

## 0.1.0

First public release.

### Included

- TypeScript SDK and its native runtime packages.
- Rust crates for contracts, core, runtime, Host, plugin SDK and the SDK facade.
- The `flektorctl` command line tool, native Host archives and first-party connectors.

### Support

- Native Host runtime artifacts target `aarch64-apple-darwin`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, `x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`.
- Durable workflow persistence is supported with PostgreSQL.
- Flektor makes no latency, throughput, capacity, or service-level commitment.
