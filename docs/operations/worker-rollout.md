# Worker rollout and replacement

## Before a rollout

Use `flektorctl worker list` or `HostAdminClient.list_workers` to record each worker's build,
capabilities, protocol range, effective slots, active leases, and drain state. Negotiation accepts the
Host's own contract digest and the earlier digests listed in its contract bundle's `compatibleWith`
field. Any other digest is rejected with `FAILED_PRECONDITION` and
`CONTRACT_DIGEST_MISMATCH`, even when protocol ranges overlap. Flektor 0.1.0 is the first release, so
its list is empty and workers must use the same digest. Later Hosts can list earlier released digests
when their wire shapes remain supported.

## Roll out a deployment build

Register the replacement worker build and confirm it is `ready` before moving new-start traffic to
it. Use the deployment rollout policy to pin or ramp new starts across ready builds. To stop new
placement to the old build while preserving its in-flight leases, set that build to `draining` with
`flektorctl host deployment set-state`. This lifecycle is distinct from `worker.drain`, which is
initiated by the worker and closes its stream after its handlers finish.

If the replacement has a problem, move the rollout policy back to the previous ready build. This
rollback affects only new starts. Existing executions keep their deployment/build pin for replay;
they are not migrated. Retire the old build only after its leases and pinned active executions have
finished. The Host rejects early retirement and reports counts without exposing execution IDs.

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
Route workers with the Host's digest or a digest in `compatibleWith` to that Host; the Host rejects
all other workers before admission and reports expected and received digest identifiers in the typed
error. After the replacement is serving work, move traffic, allow the old worker to drain, and then
retire the old Host according to its lifecycle procedure.

The protocol range does not weaken digest negotiation. Run the Rust compatibility matrix and
TypeScript negotiation tests against the reviewed `compatibleWith` list. Persisted-state versions
are a separate contract; accepting a worker digest does not migrate execution records. If the
deployment has no shared durable authority, allow outstanding work to finish before stopping the old
Host; a process restart alone does not make in-flight work durable.
