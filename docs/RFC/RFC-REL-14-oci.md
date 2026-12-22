# RFC REL-14 · Prepare offline application images for Kubernetes

**Proposed · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [deployment example](../../examples/deployment/typescript-service/deployment.yaml) runs a consumer service. [DEPLOY-02](RFC-DEPLOY-02-oci-distribution.md) covers server images and [DEPLOY-03](RFC-DEPLOY-03-kubernetes.md) covers cluster topology. This proposal prepares a specific application and its locked providers before scaling, with no dependency on a managed cluster.

## Starting point

- **First task** — Run a prepared image with external downloads denied.
- **Required inputs** — [REL-09](RFC-REL-09-offline.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Use an existing free local OCI builder and local container runtime. A local cluster is optional for development. Require real cluster evidence for Kubernetes claims. Do not create a hosted registry, paid cluster or mandatory Docker Desktop installation.
2. Build the Bun-based service first and a separate Node.js service where claimed. Verify interpreter identity in the final image. Prepare the application lock, target-specific npm dependencies, verified native payload and project bundle in a connected stage. Match CPU and libc to the final base image. Record base digest and package inventory. Exclude tokens, developer credentials, broad approvals and private build logs.
3. Transfer the image by local archive or an existing approved registry. Supply organization-specific consent, secrets and writable runtime paths separately. Start offline with distribution egress denied. Permit only declared service endpoints. Verify native sidecar execution and isolation prerequisites on the target kernel.
4. For stateless execution, test fresh replicas and cancellation during shutdown. For durable execution, require shared supported persistence and activation authority. Test recovery, fencing and pending work during a rolling restart. A cached component directory cannot serve as durable workflow storage.
5. Include readiness after component verification, graceful termination and versioned image rollback. Document how to update the verified layer for revoked packages without enabling runtime downloads.

## Acceptance and evidence

Measure cold and warm startup, distribution requests, layer size and pull bytes per node. With 100 empty replicas and 8 MB each, startup downloads could total 800 MB. Require zero component registry requests during prepared startup. Measure image transfers separately. Test wrong architecture, denied privileges and one interrupted durable worker.

## Failure and recovery

Restore an approved prior image only if trust, database schema and workflow compatibility allow it. Otherwise stop admission, preserve durable data and follow [recovery guidance](RFC-DEPLOY-05-recovery-upgrades.md). Keep plain offline installation available without Kubernetes.
