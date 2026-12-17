# Measurement: PERF-19 WP2 remote secret resolution

**Status:** Closes the WP2 measurement. One warm resolution against a Vault development server costs
174 to 179 µs at p50 over Docker loopback, against 0.04 µs for an in-memory provider. That cost does
not reach the SQL connector's per-query path: connectors read secrets through the synchronous
`SecretHandleResolver`, which the Host fills from preloaded or application-supplied values, and an
out-of-process plugin receives its secrets once per invocation. WP2 adds no cache.

## Source and environment

- Source commit: `64b1556da` (`dirty: true`: the measurement test below, added in the same change)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Backend: `hashicorp/vault:1.17` development server from `testcontainers-modules`, KV v2 mount
  `secret`, root token authentication, reached through a forwarded loopback port in Docker Desktop
- Harness: the ignored test `vault_warm_resolution_latency` in
  `infrastructure/secrets/vault/tests/vault_conformance.rs`: 20 warm-up resolutions, then 500
  samples of `VaultSecretProvider::resolve` for a 90-byte DSN, each followed by one in-memory
  `SecretProvider::resolve` for comparison

## Command

```sh
FLEKTOR_TEST_SERVICES=1 cargo test --release --locked -p flektor-infrastructure-secrets-vault \
  --test vault_conformance vault_warm_resolution_latency -- --ignored --nocapture
```

## Results

| Run | Vault p50 | Vault p90 | Vault p99 | In-memory p50 |
|---:|---:|---:|---:|---:|
| 1 | 174.0 µs | 233.5 µs | 266.5 µs | 0.04 µs |
| 2 | 178.6 µs | 213.9 µs | 249.0 µs | 0.04 µs |

## Reading

- The Vault provider reads the secret on every resolution and never caches values
  (`infrastructure/secrets/vault/src/lib.rs`). A resolution is one authenticated HTTP request, so its
  cost is a network round trip: about 0.18 ms here, more over a real network.
- The SQL connector resolves the DSN on every query through `SecretHandleResolver::resolve`
  (`connectors/sql/provider/src/postgres.rs` and `mysql.rs`). That port is synchronous. In process,
  the Host fills it from the default resolver, whose file secrets are read once at startup and
  whose environment secrets are local reads (`sdk/rust/src/host/secret_resolution.rs`), or from a
  resolver the application supplies. An out-of-process plugin gets a `ResolvedSecrets` map that the
  plugin server fetched from the Host once per invocation (`hosting/src/plugin_host/server.rs`).
  Neither path calls an asynchronous remote backend per query.
- Per-query setup is therefore the 3.8 µs DSN parse already measured
  ([record](2026-12-06-perf-19-wp2-wp4-wp6-remaining.md)), not a remote round trip. A `PoolKey` cache
  would save only that parse, which is not material against a database round trip.
- Vault does expose a rotation signal through `SecretProvider::rotation` (KV v2 version pointers),
  so the WP2 condition about rotation could be met; it is moot while no remote resolution happens
  per query.

## Limits

- Docker loopback is not a deployment network, and the development server keeps data in memory.
- An application that supplies its own synchronous `SecretHandleResolver` that blocks on a remote
  call per resolution pays this round trip on every query. That resolver is outside the Host and is
  not measured.
- Two runs on one machine.
