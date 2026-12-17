# Reference documentation inventory

This inventory identifies the source for each hand-written reference that can drift from repository contracts. Generated pages are checked by `./scripts/check.sh generated`.

| Topic | Reference | Canonical source | Generated scope |
| --- | --- | --- | --- |
| Configuration | [Configuration reference](configuration.md) | `contracts/1.0.0/schemas/runtime-config.schema.json`, `contracts/1.0.0/schemas/host-options.schema.json | ``references`` |
| Error catalog | [Error catalog](error-catalog.md) | `contracts/1.0.0/errors.json` | ``references`` |
| CLI | [CLI reference](cli.md) | Clap command model in `apps/cli/` | ``cli`` |
| Metrics | [Metrics reference](metrics.md) | `contracts/1.0.0/fixtures/observability-snapshot.json` | ``references`` |
| Operations | [Operations reference](operations.md) | `contracts/1.0.0/operation-catalog.json`, `contracts/1.0.0/operations.json` | ``references`` |
| Feature status | [Feature status](status.md) and [SDK differences](sdk-differences.md) | Versioned connector and SDK capability matrices | ``references`` |

Regenerate configuration, errors, metrics, operations, and this inventory with `./scripts/sync_generated.sh --write --only references`. Regenerate CLI help with `./scripts/sync_generated.sh --write --only cli`. The generated status and SDK difference pages are also checked in the `references` scope.
