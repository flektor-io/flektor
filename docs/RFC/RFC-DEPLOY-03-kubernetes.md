# RFC DEPLOY-03 · Provide Kubernetes reference deployments and scaling guidance

**Blocked · P3 · Deployment examples and operations**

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

Recorded on 2026-12-23. No manifest, chart, or code was added, and no cluster test was run.

### Why the first task cannot be done for the server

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
