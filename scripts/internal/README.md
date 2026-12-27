# Repository tooling map

Run project checks through [`../check.sh`](../check.sh) and generate checked-in output with
[`../sync_generated.sh`](../sync_generated.sh). Files here are implementation details of those entry points or
focused tools used by CI. Run Python tests from `scripts/tests/` through `./scripts/check.sh
scripts`; do not use helper filenames as a substitute for the supported commands.

## Responsibilities

| Area | Main helpers | Purpose |
| --- | --- | --- |
| Package and architecture | `check_architecture.py`, `check_layers.py`, `check_crate_names.py`, `hidden_bridges.py`, `check_published_packages.py` | Validate the six directly publishable Rust owners and enforce package ownership and dependency direction. |
| Contracts and generated files | `generate_*.py`, `generated_scopes.py`, `sync_session_*_surface.py`, `generate_host_options_types.py`, `render_status.py` | Produce or select versioned contract bundles, API snapshots, declarations, catalogs, schemas, feature aliases, reference pages, and SDK inventories. Use `sync_generated.sh` to invoke them. |
| Repository policies | `check_*.py`, `check_*.sh`, `error_message_scanner.py`, `rust_production_scanner.py` | Implement the gates dispatched by `check.sh`: API and contract checks, dependency and MSRV policy, documentation, licenses, configuration, errors, observability, and release scope. |
| CI selection | `ci_affected.py`, `ci_changed_sdks.py`, `ci_platform_paths.py`, `regen_affected.py` | Map changed paths to package, platform, SDK, and generated-file work. Keep their routing covered by the matching tests. |
| CI measurement | `ci_contention.py` | Report Actions queue, runtime, cache restores, and pull request revision latency. It only reads. |
| Release and packages | `release_*.py`, `changelog.py`, `check_published_sdk.sh`, `package_*.py`, `publish_plugin_packages.py`, `sign_release_artifacts.py`, `generate_sboms.py`, `generate_third_party_notices.py` | Validate versions and SDK profiles, build clean consumers, package the workspace owners, and prepare signed or compliance artifacts. Publication is an explicit owner action through a release workflow or the documented manual runbook. |
| Artifact size | `artifact_sizes.py`, `wasm_size_report.py`, `measure_heavy_dependencies.sh` | Report dependency and artifact sizes and enforce accepted size budgets. |
| Test and environment support | `conformance.py`, `sdk_playground.py`, `verify_quickstarts.py`, `check_env.py`, `timing.*`, `run_flaky_detection.sh`, `run_mutants.sh` | Support focused conformance, local setup checks, examples, timing, and opt-in quality experiments. |

## Policy data

The JSON files beside these helpers are reviewed inputs, not generated reports. They define local
tool versions, release artifacts, connector promotion and growth policy, runtime configuration
classification, expected-value handling, language exceptions, and narrowly scoped security
exceptions. Update an inventory entry with its owning implementation or policy change, then run the
matching `check.sh` suite. Do not add reports or one-off campaign output here.

Focused tests are named `test_<helper>.py` or by the behavior they cover in `scripts/tests/`.
Remove a helper and its tests together when its entry point, policy, or product behavior is retired.
The complete entry-point inventory, line counts, focused-test links, suites, owners, and dispositions
is maintained in [`docs/development/tooling-inventory.md`](../../docs/development/tooling-inventory.md).
