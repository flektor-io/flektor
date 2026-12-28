# Worker rollout and replacement

## Before a rollout

Use `flektorctl worker list` or `HostAdminClient.list_workers` to record each worker's build,
capabilities, protocol range, effective slots, active leases, and drain state.

## Identify eligible peers

Do this before you drain a cohort. The Host compares contract digests in two places, with different
rules:

| Check | Host that advertises its built-in digest | Host that advertises another digest |
| --- | --- | --- |
| `Negotiate` handshake | Its own digest, or a digest in `compatibleWith` | Its own digest only |
| Worker activation stream, `durable-worker-activation-v1` | Its own digest only | Its own digest only |

A Host advertises another digest only when the application passes one to
`EngineGrpcService::with_contract_digest`. A rejected digest returns `FAILED_PRECONDITION` with
`CONTRACT_DIGEST_MISMATCH`, even when protocol ranges overlap. The product minor version and the
error catalog version must also match; they fail with `MINOR_VERSION_MISMATCH` and
`ERROR_CATALOG_VERSION_MISMATCH`.

The `compatibleWith` list can be empty. When it has entries, a listed peer can complete `Negotiate`
and still be rejected when it opens the activation stream. The TypeScript graph, code activation,
and NestJS workers declare `durable-worker-activation-v1`, so give them the Host's own digest. The
reason for a listed draft digest is recorded in
[feature 24](../features/24-versioning-compatibility-and-contracts.md).

1. Read the digest of the target Host. A successful `Negotiate` response reports the accepted digest,
   and a digest rejection reports the `expected` and `received` digests. Over Connect, a `{}` request
   offers the digest compiled into the Host, so a Host that advertises that digest answers with it.
2. Read the digest of each worker from the artifact it was built from, such as
   `CLIENT_CONTRACT_DIGEST` in the TypeScript client. `flektorctl worker list` shows `contractDigest`
   only for deployment builds, which is the value declared when the build was registered. Its worker
   entries and `flektorctl host status` do not report a digest.
3. Compare the two with the table. Keep a worker that is not eligible for the target Host attached to
   the previous Host until its replacement is ready.

## Roll out a deployment build

Register the replacement worker build and confirm it is `ready` before moving new-start traffic to
it. Use the deployment rollout policy to pin or ramp new starts across ready builds. To stop new
placement to the old build while preserving its in-flight leases, set that build to `draining` with
`flektorctl host deployment set-state`. This lifecycle is distinct from `worker.drain`, which is
initiated by the worker and closes its stream after its handlers finish.

Retire the old build only after its leases and pinned active executions have finished. The Host
rejects early retirement and reports counts without exposing execution IDs.

## Roll back

Moving the rollout policy back to the previous ready build changes the placement of new starts, and
nothing else:

| State | What the placement rollback does | What returns it |
| --- | --- | --- |
| New starts | They go to the previous build | The rollout policy |
| Executions pinned to the replacement build | They keep that pin for replay. Keep its workers | They finish on that build |
| [Migrated or re-pinned executions](engine-upgrades.md) | Nothing | A new reviewed migration or re-pin |
| Persisted records and database schema | Nothing | A compatible reader, or a restore |

Before a new build writes, record which build can read those writes. A contract digest says nothing
about it. The record version rules are in
[feature 24](../features/24-versioning-compatibility-and-contracts.md). A PostgreSQL migrator accepts
a module or a schema file that its build does not have only when that file [declares that the build can
still use it](../../hosting/postgres.md#earlier-binaries-after-a-migration). After any other schema
file, an older Host cannot use the database. If no test shows that the previous build reads a new
write, do not plan on it: keep a backup taken before the upgrade, or recover forward with the newer
build.

## Replace a worker

Identity, capabilities, queues, scopes, and protocol range are startup properties. Start the
replacement as a new process with a different `worker_instance_id` and the same capabilities and
protocol range as the worker being replaced. Provide its new worker credential and endpoint
together; worker tokens do not use the in-place `ADMIN` or `ENGINE` accepted-token windows. The
replacement's `reconnect_manifest` reconciles outstanding leases. Confirm registration and effective
capacity with `flektorctl worker list`, and confirm the old stream cannot complete work after the new
session is active.

Move traffic to the replacement, then have the old worker drain itself and close its stream. In
TypeScript, the shutdown sequence is:

```ts
await worker.drain;
await worker.close;
```

Do not edit worker identity or placement properties while it has active work. Reusing an activation
after a lost session is at-least-once; the stable `idempotency_key` allows the effect owner to
deduplicate external work. The worker API and current-session fencing are documented in
[20 — Host, workers, and remote execution](../features/20-host-workers-and-remote-execution.md).

## Move endpoints and credentials

For worker, capability-provider, sidecar, and PortBridge credentials, follow the replacement order
from: generate a
new high-entropy credential, start the replacement endpoint, confirm it is ready, move clients and
proxy or mesh forwarding to the replacement, then drain the old process and retire its credential.
Move a worker endpoint and its credential as a pair. The `ADMIN` and `ENGINE` token windows are
separate and do not apply to worker tokens. SDK token providers are read on reconnect, but a healthy
worker stream is not proactively renewed before the overlap deadline; use a replacement process
when the worker credential or endpoint changes.

Rust consumers can open the engine gRPC listener with
`flektor_sdk::worker::ActivationWorker::connect(connection, hello, handshake_timeout)` under the
`protocol` feature. `hello` is the canonical `WorkerHello`, including deployment, build, supported
workflows, and reconnect leases. The startup timeout covers connection, TLS, contract negotiation,
and admission; established streams have no implicit lifetime timeout. HTTPS uses bundled WebPKI trust
roots. Send heartbeats and fenced receipts/completions through `send`, consume engine frames with
`receive`, and call `close` or drop the client to cancel both directions. Supply a fresh credential
and session when reconnecting. The session's `activations.connection` describes its Connect
listener; configure the gRPC worker listener explicitly for this client.

## Replace a Host or deploy mixed versions

Deploy the target Host before attaching its target-version workers. Keep the previous compatible
Host and workers available until the new Host is ready and a target-version worker has registered.
Route to that Host only the workers that are [eligible for it](#identify-eligible-peers); the Host
rejects all other workers before admission and reports expected and received digest identifiers in the
typed error. After the replacement is serving work, move traffic, allow the old worker to drain, and then
retire the old Host according to its lifecycle procedure.

The protocol range does not weaken digest negotiation. Run the Rust compatibility matrix and
TypeScript negotiation tests against the reviewed `compatibleWith` list. Persisted-state versions
are a separate contract; accepting a worker digest does not migrate execution records. If the
deployment has no shared durable authority, allow outstanding work to finish before stopping the old
Host; a process restart alone does not make in-flight work durable.
