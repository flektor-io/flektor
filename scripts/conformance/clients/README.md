# Remote client scenarios

## Public workflow API

`workflow_api.py` is an independent wire client of `flektor.api.v1.WorkflowService`. It starts a disposable
server, registers the workflows of
[`workflow-api-conformance.json`](../../../contracts/1.0.0/fixtures/workflow-api-conformance.json), and runs
the scenarios over HTTP/JSON. `--also` then runs another client against the same server:

```sh
cargo build -p flektor-app-cli --bins
python3 scripts/conformance/clients/workflow_api.py --server target/debug/flektor-server \
  --also bun sdk/typescript/packages/client/scripts/workflow-api-conformance.ts
```

The TypeScript client uses the generated bindings, so generate them first with
`./scripts/sync_generated.sh --write --only contracts` and `bun run generate` in `sdk/typescript`. The Rust
client is the test `apps/cli/tests/workflow_api.rs`; it runs every scenario over gRPC and over HTTP/JSON.

## Private control pilot

`scenarios.json` describes what any remote client must observe, without a reference to a programming
language. `remote_client.py` runs it with the Python standard library only. It is a private pilot for
[RFC SDK-15](../../../docs/RFC/RFC-SDK-15-remote-clients-workers.md), not a supported client: it calls
`ControlService`, which is not a public contract.

Start a server on the loopback address, set its token, and run the scenarios:

```sh
export FLEKTOR_TOKEN='<the token of the test server>' # gitleaks:allow (placeholder)
FLEKTOR_ORGANIZATION=acme flektor-server &
python3 scripts/conformance/clients/remote_client.py --organization acme
```

The command prints one line for each scenario and exits with 1 if one of them fails. It registers the
shared order workflow, so use a disposable server.
