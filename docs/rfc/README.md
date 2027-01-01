# RFCs

RFCs describe intended behavior. Versioned contracts and the owning source define current behavior.

## Release 0.2.0

Start with the [binding decisions and compatibility rules](0.2.0/decisions.md).

Open the [implementation guide](0.2.0/README.md) and [64 work orders](0.2.0/pull-requests/README.md).

Start with the [implementation plan and PR dependencies](implementation-0.2.0.md).
The [integrated baseline](evidence-0.2.0.md) distinguishes reproduced issues from proposed tests.

| RFC | Subject | Depends on |
| --- | --- | --- |
| [RFC 0012](0012-compatibility.md) | Release compatibility and evidence | - |
| [RFC 0013](0013-host-composition.md) | Typed Host composition and preflight | 12 |
| [RFC 0014](0014-session-lifecycle.md) | Session cancellation, deadlines and results | 12 |
| [RFC 0015](0015-control-recovery.md) | Execution identity and recoverable commands | 12 |
| [RFC 0016](0016-artifact-integrity.md) | Public artifact access and exact reads | 12 |
| [RFC 0017](0017-kernel-parity.md) | Kernel documents, expressions and callback types | 12 |
| [RFC 0018](0018-remote-adapters.md) | Remote port streams, fallback and shutdown | 13 |
| [RFC 0019](0019-durable-adapters.md) | Custom persistence, queues and external effects | 18 |
| [RFC 0020](0020-replay-migrations.md) | Persisted upgrades, migration receipts and rollback | 15 |
| [RFC 0021](0021-state-races.md) | Human decisions, timers and concurrent ownership | 19,20 |
| [RFC 0022](0022-storage-modules.md) | PostgreSQL readiness and remaining modules | 13,19,20,23A for 22I |
| [RFC 0023](0023-admin-parity.md) | Control surface and administrative parity | 15 |
| [RFC 0024](0024-provider-profiles.md) | Provider availability and real service contracts | 13,18 |
| [RFC 0025](0025-connector-promotion.md) | Connector and extension conformance | 19,24 |
| [RFC 0026](0026-diagnostics.md) | Error contracts, scope and observability | 13,15,18 |
| [RFC 0027](0027-developer-experience.md) | Typed workflow journeys and public imports | 13,14,15,16,17,23,26 |
| [RFC 0028](0028-bounded-performance.md) | Bounded performance and resource regressions | 14,17,19,25,26 |
| [RFC 0029](0029-installed-release.md) | Installed artifacts and final compatibility rehearsal | 21,22,24,25,26,27,28,30 |
| [RFC 0030](0030-connectors-from-package-registries.md) | Registry packaging, owner verification and offline admission | 0011,12,13,18,24,25,26,27 |

## Adapter exposure

Goal: every adapter that the repository implements is selectable and documented from the SDKs.

RFCs 0001 through 0011 target 0.1.3. The decisions below concern that release only.

| RFC | Subject | Depends on |
| --- | --- | --- |
| [0001](0001-adapter-exposure-model.md) | Common configuration, secrets, composition, and release rules | None |
| [0002](0002-vault-secrets.md) | Vault secrets | 0001 |
| [0003](0003-redis-coordination.md) | Redis flow control, cache, and circuit breakers | 0001 |
| [0004](0004-kafka-queue-and-ingress.md) | Kafka job queue and event ingress | 0001, `quarantine` module from 0008 for ingress |
| [0005](0005-s3-object-storage.md) | S3 blobs, artifacts, catalogs, and archive | 0001, `artifacts` module from 0008, 0007 for archive |
| [0006](0006-http-ingress.md) | HTTP CloudEvents and GitHub ingress | 0001 |
| [0007](0007-business-audit.md) | Business audit with a durable PostgreSQL store | 0001 |
| [0008](0008-postgres-modules.md) | PostgreSQL modules that only create tables | 0001 |
| [0009](0009-oidc-identity.md) | OIDC caller identity | 0001 |

## Observability

| RFC | Subject | Depends on |
| --- | --- | --- |
| [0010](0010-workflow-observability.md) | Operator logs, runtime events, and node inputs and outputs | None |

## Distribution

| RFC | Subject | Depends on |
| --- | --- | --- |
| [0011](0011-publish-cli.md) | Install `flektorctl` from crates.io or npm | None |

## 0.1.3 owner decisions

Taken on 2026-12-30, and the first one revised on 2026-12-31:

1. All capabilities ship in the same release, 0.1.3. On 2026-12-31 this replaced the earlier target
   of 0.2.0. It is an exception to the
   [versioning policy](../reference/versioning-policy.md#exception-for-013), under which additions
   increment the minor version during 0.x.
2. Cross-module dependencies are resolved inside 0.1.3.
3. OIDC caller identity is part of the scope.

## 0.1.3 delivery order

One release does not mean one change. Merge in this order, so that each dependency lands first:

1. 0001, then 0002.
2. The `quarantine` and `artifacts` modules of 0008, then 0003, 0004, 0005, and 0006.
3. 0007, the `retention` module, and then S3 archive.
4. The other modules of 0008, and 0009.

## 0.1.3 release scope

The deployment catalog lists `redis`, `kafka`, `objects-s3`, `vault`, and `audit` as not announced.
Each RFC moves its entry to supported only when its acceptance criteria pass.
