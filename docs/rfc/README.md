# RFCs

Proposals that are not implemented yet. An RFC describes intent. Source code and versioned
contracts define behavior until the work of an RFC lands.

## Adapter exposure

Goal: every adapter that the repository implements is selectable and documented from the SDKs.

All RFCs in this table target 0.1.3.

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
| [0012](0012-connectors-from-package-registries.md) | Distribute connectors through crates.io and npm, targets 0.2.0 | 0011 |

## Owner decisions

Taken on 2026-12-30, and the first one revised on 2026-12-31:

1. All capabilities ship in the same release, 0.1.3. On 2026-12-31 this replaced the earlier target
   of 0.2.0. It is an exception to the
   [versioning policy](../reference/versioning-policy.md#exception-for-013), under which additions
   increment the minor version during 0.x.
2. Cross-module dependencies are resolved inside 0.1.3.
3. OIDC caller identity is part of the scope.

## Delivery order

One release does not mean one change. Merge in this order, so that each dependency lands first:

1. 0001, then 0002.
2. The `quarantine` and `artifacts` modules of 0008, then 0003, 0004, 0005, and 0006.
3. 0007, the `retention` module, and then S3 archive.
4. The other modules of 0008, and 0009.

## Release scope

The deployment catalog lists `redis`, `kafka`, `objects-s3`, `vault`, and `audit` as not announced.
Each RFC moves its entry to supported only when its acceptance criteria pass.
