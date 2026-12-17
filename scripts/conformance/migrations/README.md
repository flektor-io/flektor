# PostgreSQL migration conformance

These opt-in checks exercise durable migration receipts against PostgreSQL. The response-loss
proxies discard the first successful Apply response so the Rust SDK, TypeScript SDK, and CLI must
recover the persisted receipt before retrying the same command. The cases also verify changed
command content conflicts and stale-plan rejection.

## Start the conformance Host

Use a disposable PostgreSQL database and a schema reserved for this campaign. The Host explicitly
applies the PostgreSQL migrations to that schema before it starts listening:

```sh
export FLEKTOR_MIGRATION_CONFORMANCE_TOKEN=local-conformance-token-0000000000000000000000000000000000000000
export FLEKTOR_MIGRATION_CONFORMANCE_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable'
export FLEKTOR_MIGRATION_CONFORMANCE_SCHEMA=flektor_migration_conformance
cargo run --locked -p flektor-app-loopback --features conformance --bin flektor-migration-conformance-host
```

The Host prints its gRPC and Connect endpoints. Keep it running while the clients execute. The
database URL is read as a secret and is not logged.

## Rust and TypeScript clients

Start the Connect response-loss proxy in a second terminal using the Host's Connect endpoint:

```sh
python3 scripts/conformance/migrations/drop_first_apply_response.py \
  --upstream http://127.0.0.1:<connect-port>
```

Then run the focused suites with the proxy endpoint and the same token:

```sh
export FLEKTOR_MIGRATION_LIVE_ENDPOINT=http://127.0.0.1:<proxy-port>
export FLEKTOR_MIGRATION_LIVE_TOKEN=local-conformance-token-0000000000000000000000000000000000000000
cargo test --locked -p flektor-sdk --features protocol,http --test migration_live_host -- --ignored --nocapture
(cd sdk/typescript && bun test packages/sdk/src/__tests__/migration-live-host.test.ts)
```

## CLI client

Start the gRPC response-loss proxy against the Host's gRPC endpoint:

```sh
python3 scripts/conformance/migrations/drop_first_apply_grpc_response.py \
  --upstream http://127.0.0.1:<grpc-port>
```

Set the proxy endpoint and run the CLI conformance flow:

```sh
export FLEKTOR_MIGRATION_LIVE_GRPC_ENDPOINT=http://127.0.0.1:<grpc-proxy-port>
export FLEKTOR_MIGRATION_LIVE_TOKEN=local-conformance-token-0000000000000000000000000000000000000000
export FLEKTORCTL_BIN=target/debug/flektorctl
python3 scripts/conformance/migrations/live_cli_conformance.py
```

The CLI check covers plan, Apply, receipt lookup, duplicate command recovery, changed-content
conflict, stale-plan rejection, and the returned scope, command ID, receipt, and applied revision.
Each client uses its own seeded execution. Use a fresh schema for a full run because these
executions and receipts are durable.
