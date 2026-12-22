# RFC DEPLOY-03 · Provide Kubernetes reference deployments and scaling guidance

**Proposed · P3 · Deployment examples and operations**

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
