# RFC DEPLOY-03 · Provide Kubernetes reference deployments and scaling guidance

**Partially implemented · P3 · Deployment examples and operations**

## Context and problem

The [existing deployment](../../examples/deployment/typescript-service/deployment.yaml)
runs a single application replica with probes, a secret reference and shutdown grace.
Flektor volatile state is process-local. Durable multi-Host operation requires shared
PostgreSQL and durable activation authority as described in
[worker topology](../features/20-host-workers-and-remote-execution.md). Workers connect
to a Host and advertise capacity. Core has no need for Kubernetes APIs.

## Starting point and prerequisites

**First task** — Validate one replica and a controlled drain.

- Use verified image digests and configuration inputs from [DEPLOY-02](RFC-DEPLOY-02-oci-distribution.md).
- Use a tested recovery and upgrade procedure from [DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Provide rendered reference manifests for one volatile synchronous service and
   a separate durable service. Include Services, resource settings, secret references,
   probe routes proven by the server, graceful shutdown and network boundaries.
   Keep asynchronous volatile requests on their owning instance or explicitly reject
   unsupported routing. Affinity cannot recover a lost process.
2. Add durable multi-replica examples with a controlled migration Job and independently
   scaled worker Deployments by capability. Verify HTTP/2 streaming through the chosen
   gateway. Configure external TLS, restricted service identities and bounded pool totals.
3. Package the proven resources as a Helm chart. Document values, supported combinations,
   version pins and upgrade order. Scale on measured queue age, available slots and
   CPU. Derive requests and grace periods from workloads. Include disruption handling.
4. Publish a troubleshooting guide for failed readiness, stale leases, exhausted
   connections, missing credentials and stuck drain. Defer a custom operator.

## Acceptance criteria

Render and validate both profiles. In a disposable cluster test pod replacement during
work, concurrent scale-out, rolling updates, unavailable database, token rotation and
a worker disappearing after an effect. Verify fenced recovery, stream reconnection and
no hidden public listeners. Record replica count, pool usage, error rate and drain time.

## Scope and rollback

Keep cluster tests separate from unit checks. Mark untested topologies pending.
Rollback uses previously tested images and chart values compatible with the current
schema. Never run destructive migrations automatically from chart rollback hooks.

## Verification and handoff

Use isolated local environments and the owning application or Host tests. For Rust
edits run `bash ./scripts/check.sh fast <package>` and focused tests. Capture fixture
versions and cleanup outcomes. Rendered configuration alone cannot prove runtime behavior.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

Recorded on 2026-12-23. The first review found the limits below. The later sections replace them.

### Why the first task could not be done for the server

- **No reachable listener.** `flektor-server` refuses any address outside loopback. A Kubernetes Service
  sends traffic to the address of the pod, so it cannot reach the server. Only a sidecar in the same pod
  can.
- **No durable profile.** The server stores executions in memory only. Several replicas would not share
  work, and a replaced pod would lose it. The migration Job, worker scaling, and Helm chart of this RFC
  assume durable storage.
- **No cluster.** This computer has `kubectl` without a configured cluster, and neither `kind` nor `helm`.

The first two limits are decisions in
[ADR 0004](../architecture/adr-0004-server-product.md). A manifest that works around them with a proxy
would expose a single static token, which that decision rejects.

### What exists

The [TypeScript service manifest](../../examples/deployment/typescript-service/deployment.yaml) runs one
replica with startup, liveness, and readiness probes, a 45-second grace period, a 10-second drain, a secret
reference, and a read-only root filesystem.

### To unblock

1. The owner decides on ADR 0004: durable storage, authentication, and the listener.
2. A disposable cluster is available, for example with `kind`.
3. Then validate one replica and a controlled drain before any chart. Use the recovery limits recorded in
   [DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md), in particular that a Host without PostgreSQL keeps its
   Kafka partitions while its readiness probe fails.

### Owner decision, 2026-12-23

The owner reopened ADR 0004. The server work comes first; a cluster test follows it.

The first two limits above no longer apply: `flektor-server --config` has durable storage, verified callers, and
a listener outside loopback. See [DEPLOY-01](RFC-DEPLOY-01-server-product.md).

### Cluster test, 2026-12-23

The [server example](../../examples/deployment/server/README.md#run-it-on-kubernetes) now has a volatile
manifest, a migration Job, a durable manifest, and a troubleshooting table.
`scripts/smoke-kubernetes.sh` applies them to a disposable cluster with one node (Kubernetes v1.37.0 in
Docker). The binaries were not optimized, so the times are not performance figures. Two complete runs in a
row passed:

| Check | Result |
| --- | --- |
| One volatile server | Every order finished: 36 of 36 in the first run |
| Public listeners | No Service has a public address; the administration port does not answer from another pod |
| Both durable pods killed during work | A server was ready after 1 to 2 s and finished the work |
| Three replicas | 9 database connections in total |
| Rolling update | 6 s |
| Load during replacement, scale-out, and update | 113 of 113 and 136 of 136 orders finished. The client repeated 15 and 11 requests with the same idempotency key, and no order ran twice |
| PostgreSQL stopped during work | No server was ready after 4 s |
| PostgreSQL started again | Three servers were ready after 2 to 3 s, and 31 of 31 and 32 of 32 orders finished |
| New signing key | Accepted after 1 to 2 s without a restart |

The test found that servers were ready after an outage but did no work. Three causes were fixed:

- A pool connection to an address that left the network was tested without a time limit.
- A heartbeat without an answer stopped every later heartbeat.
- One failed receive ended the worker, and readiness did not report it.

Each has a regression test: `silent_connections_do_not_block_the_pool`,
`a_heartbeat_without_an_answer_does_not_stop_the_next_one`,
`worker_loop_receives_again_after_the_storage_was_away`, and `a_host_whose_worker_failed_is_not_ready`.

### Not covered

- **Network policy.** The manifest has one, but the test cluster does not enforce it: its kernel cannot
  program the rules. The script skips that check only with `SKIP_NETWORK_POLICY=1`.
- **Helm in a cluster.** The chart was added on 2026-12-24. `helm lint` passes, and its output equals the
  manifests (`test_server_helm_chart`, 2 passed). No `helm install` or upgrade ran in a cluster.
- **Remote workers and scaling by capability.** `flektor-server` does not offer remote workers.
- **A worker that disappears after an effect.** [DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md) tests it with
  two Hosts, not in a cluster.
- **Gateway HTTP/2 streams, external TLS, several nodes, and scaling on queue age.**
