# ADR 0003: Keep one repository

**Status:** Accepted in December 2026. RFC [ARCH-05](../RFC/RFC-ARCH-05-repository-boundaries.md) asked
for this assessment.

## Decision

The engine, contracts, Host, SDKs, Plugin SDK, connectors, and shared fixtures stay in this repository.
A component leaves only when it meets the five criteria below. Independent releases do not need a
separate repository.

## The assessed case

The Docker provider was assessed on paper, because it is small and has its own sidecar.

| Criterion | Finding | Met |
| --- | --- | --- |
| Stable, documented consumption contract | It uses the public `flektor-plugin-sdk`, but also `flektor-host` and `flektor-docker`. No version of these packages is published yet. | No |
| Clean build outside the checkout | All Flektor dependencies are workspace dependencies. The provider is marked `publish = false`. | No |
| Independent tests and publication | Its promotion test needs `flektor-hosting-testkit`, which is internal. The plugin index is signed for the complete catalog. | No |
| Named maintenance and incident owner | `CODEOWNERS` assigns every path to the same maintainers. | No |
| Release coupling costs more than coordination | The repository history has two commits that touch the provider. Both are repository-wide changes. There is no provider-only change to measure. | No evidence |

## The two designs compared

| Change | One repository | Separate repository |
| --- | --- | --- |
| Fix only in the provider | One change. `./scripts/check.sh affected` selects the provider and its dependents. The catalog index is signed again. | One change in the provider repository, then an index update here. Two pipelines and two release records. |
| Change in a shared contract | One change updates the contract, fixtures, Host, and providers together. | The contract is released first. Each provider then updates, and a compatibility matrix covers the versions between both releases. |
| Security update of a shared dependency | One lockfile | One lockfile for each repository |
| Recovery from a bad release | Publish a newer index with the previous artifact | The same, plus a coordinated revert if the contract changed |

Extraction would add an unowned compatibility matrix, which is a reason to reject it.
[Component loops](../development/component-loops.md) already give a provider its own fast validation.

## Boundaries that apply inside the repository

- Connector providers: separate packages and separate signed archives. Independent versions depend on
  RFC [PLUGIN-02](../RFC/RFC-PLUGIN-02-independent-releases.md).
- Clients for other languages: may live here as private pilots until they have an owner and a release policy.
- Charts and server images: released from here, from verified artifacts.
- Optional management services: they must use supported operations, as [ADR 0002](adr-0002-engine-and-platform-boundary.md) says.

## When to reconsider

Review this decision when a component has its own maintainers, when the packages it consumes are
published, or when three consecutive releases were delayed only by that component. A proposal must cover
issue history, provenance, the compatibility window, release order, rollback, and the owner of the
cross-repository CI.
