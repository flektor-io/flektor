# RFCs

Proposals that are not implemented yet. An RFC describes intent. Source code and versioned
contracts define behavior until the work of an RFC lands.

## Adapter exposure

Goal: every adapter that the repository implements is selectable and documented from the SDKs.

| RFC | Subject | Target | Depends on |
| --- | --- | --- | --- |
| [0001](0001-adapter-exposure-model.md) | Common configuration, secrets, composition, and release rules | 0.1.3 | None |
| [0002](0002-vault-secrets.md) | Vault secrets | 0.1.3 | 0001 |
| [0003](0003-redis-coordination.md) | Redis flow control, cache, and circuit breakers | 0.1.3 | 0001 |
| [0004](0004-kafka-queue-and-ingress.md) | Kafka job queue and event ingress | 0.1.3 | 0001, `quarantine` module from 0008 for ingress |
| [0005](0005-s3-object-storage.md) | S3 blobs, artifacts, catalogs, and archive | 0.1.3 | 0001, `artifacts` module from 0008, 0007 for archive |
| [0006](0006-http-ingress.md) | HTTP CloudEvents and GitHub ingress | 0.1.3 | 0001 |
| [0007](0007-business-audit.md) | Business audit with a durable PostgreSQL store | 0.1.4 | 0001 |
| [0008](0008-postgres-modules.md) | PostgreSQL modules that only create tables | 0.1.4 | 0001 |
| [0009](0009-oidc-identity.md) | OIDC caller identity | 0.1.3, to be confirmed | 0001 |

## Decisions that the owner must take first

1. **Version numbers.** The [versioning policy](../reference/versioning-policy.md) says that during
   0.x compatible additions increment the minor version. 0.1.3 and 0.1.4 are patch versions. Either
   ship these capabilities in the Incubating ring, which has no compatibility promise, or renumber to
   0.2.0 and 0.3.0. This proposal assumes Incubating in 0.1.3 and 0.1.4.
2. **Order across versions.** S3 artifacts need the `artifacts` module, Kafka ingress needs the
   `quarantine` module, and S3 archive needs `retention` and a business-audit store. These are
   planned for 0.1.4. This proposal moves `artifacts` and `quarantine` into 0.1.3 and leaves S3
   archive in 0.1.4.
3. **Release scope.** The deployment catalog lists `redis`, `kafka`, `objects-s3`, `vault`, and
   `audit` as not announced. Each RFC moves its entry to supported only when its acceptance criteria
   pass.
