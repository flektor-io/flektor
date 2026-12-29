# Connectors

## Owns

First-party workflow operator contracts, provider packages, connector status, and the 1.0 connector
catalog.

## Depends on

The neutral plugin API and shared transport-neutral contracts. Providers use the capabilities
declared by their connector.

## Does not own

Core engine behavior or other connector implementations. Core does not depend on connectors, and
connectors do not depend on one another.

Connectors define workflow operators through the neutral plugin API. Each connector owns its
descriptor, schemas, typed configuration, limits, and error mapping. Provider-specific clients and
credentials stay in the connector's `provider/` package or in the Host.

Connectors may depend on the plugin API, their declared Host capabilities, and shared neutral
contracts. They must not depend on Core implementation crates or on another connector. Core does
not depend on connectors.

The versioned inventory and release status are maintained in
[`connector-status.json`](../contracts/1.0.0/connector-status.json) and the
[first-party catalog](../contracts/1.0.0/first-party-connector-catalog.json). User-facing
operator behavior is summarized in [Feature 18](../docs/features/18-connectors.md); detailed
provider behavior lives in the connector's feature guide.

When adding a connector, add its package and ownership rule deliberately, test its contract beside
the implementation, and update the versioned catalog and feature documentation. Run
`./scripts/check.sh scripts`, the owning package tests, and the full workspace suite.

When changing an operator descriptor, keep its input/output schemas, effect declaration, limits, and
catalog example together. Regenerate the shared operation catalog with
`./scripts/sync_generated.sh --write --only operation-catalog`, then check it with
`./scripts/sync_generated.sh --check --only operation-catalog,contracts`.

## Connector growth

The `connector growth` gate in `scripts/internal/check_connector_growth.py` keeps the checked-in
package baseline aligned with the 1.0 catalog. While any connector is `capability-forwarding`, a
new package needs an approved exception recorded in
`scripts/internal/connector-growth-exceptions.json`; once all entries are operational, additions
or removals update the baseline and catalog together.
