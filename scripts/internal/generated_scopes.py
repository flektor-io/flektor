#!/usr/bin/env python3
"""Select generated-file scopes from repository paths."""

from __future__ import annotations

import argparse
import fnmatch
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCOPE_RULES = (
    (
        "schemas",
        (
            "contracts/1.0.0/schemas/host-options.schema.json",
            "contracts/1.0.0/schemas/runtime-config.schema.json",
            "scripts/schemas/*",
            "scripts/internal/generate_host_options_schema.py",
            "engine/runtime/src/runtime_config_registry.rs",
            "engine/runtime/examples/export_runtime_config_registry.rs",
        ),
    ),
    (
        "authoring",
        (
            "contracts/1.0.0/schemas/authoring.schema.json",
            "scripts/internal/generate_authoring_contract.py",
        ),
    ),
    (
        "host-options-types",
        (
            "scripts/internal/generate_host_options_types.py",
            "scripts/internal/host_options_range_renderer.py",
            "scripts/internal/host_options_type_renderers.py",
            "scripts/sync_generated.sh",
            "sdk/metadata/inventory/host-options-inventory.json",
            "sdk/typescript/packages/sdk/src/host-options-types.generated.ts",
            "contracts/1.0.0/schemas/host-options.schema.json",
        ),
    ),
    (
        "contracts",
        (
            "contracts/*",
            "hosting/code-contracts/*",
            "transport/proto/*",
            "plugins/host/proto/*",
            "scripts/internal/generate_contract_bundle.py",
            "scripts/internal/generate_kernel_conformance.py",
            "scripts/internal/check_generated_manifest.py",
            "scripts/tests/test_contract_bundle.py",
            "sdk/metadata/generated/generated-manifest.json",
            "hosting/src/transport_impl/contract_bundle.rs",
            "sdk/typescript/packages/client/.generated/contracts/*",
        ),
    ),
    (
        "operation-catalog",
        (
            "contracts/1.0.0/operation-catalog.json",
            "contracts/1.0.0/fixtures/operation-catalog-patterns.json",
            "contracts/1.0.0/schemas/operation-catalog.schema.json",
            "contracts/1.0.0/schemas/authoring-operations.schema.json",
            "scripts/internal/generate_operation_catalog.py",
            "scripts/operation-catalog/**",
            "engine/core/src/application/semantic/catalog.rs",
            "engine/core/src/application/semantic/explain.rs",
        ),
    ),
    (
        "admin-catalog",
        (
            "contracts/1.0.0/operations.json",
            "scripts/internal/generate_admin_catalog.py",
            "scripts/sync_generated.sh",
            "scripts/internal/generated_scopes.py",
            "sdk/typescript/packages/client/src/admin-catalog.generated.ts",
        ),
    ),
    (
        "api",
        (
            "src/*",
            "engine/runtime/src/runtime_config_registry.rs",
            "engine/core/src/lib.rs",
            "engine/core/src/engine_api/mod.rs",
            "engine/host-api/Cargo.toml",
            "engine/host-api/src/**",
            "engine/runtime/src/lib.rs",
            "plugins/api/*",
            "hosting/src/code/*",
            "api/public-api/*",
            "scripts/internal/check_api.sh",
            "scripts/sync_generated.sh",
        ),
    ),
    (
        "dts",
        (
            "sdk/typescript/packages/sdk/*",
            "sdk/typescript/api/typescript/*",
            "sdk/typescript/scripts/update-dts-baselines.ts",
            "sdk/typescript/scripts/check-dts-baselines.ts",
        ),
    ),
    (
        "expressions",
        (
            "engine/core/src/expressions/aggregate.rs",
            "engine/core/src/expressions/budget.rs",
            "engine/core/src/expressions/catalog.rs",
            "engine/core/src/expressions/math.rs",
            "engine/core/src/expressions/numeric.rs",
            "engine/core/src/expressions/operators.rs",
            "engine/core/src/expressions/operators/*",
            "engine/core/src/expressions/plan/*",
            "engine/core/src/expressions/plan/durable.rs",
            "engine/core/src/expressions/resolve.rs",
            "engine/core/examples/export_operator_catalog.rs",
            "engine/core/src/application/operators/dsl_schema.rs",
            "engine/core/src/application/validate/expressions.rs",
            "scripts/internal/generate_expression_catalog.py",
            "scripts/sync_generated.sh",
            "sdk/typescript/packages/core/src/expressions.ts",
            "sdk/typescript/packages/core/src/expressions.generated.ts",
            "sdk/typescript/packages/core/src/expressions.generated.part*.ts",
            "sdk/typescript/packages/core/src/expressions.types.generated.ts",
            "sdk/typescript/packages/core/src/__tests__/expressions.test.ts",
            "docs/features/03-values-types-and-serialization.md",
        ),
    ),
    ("cli", ("apps/cli/*", "docs/reference/cli.md", "scripts/internal/generate_cli_docs.py")),
    (
        "decision-records",
        (
            "docs/RFC/RFC-*.md",
            "docs/architecture/decisions/*",
            "scripts/internal/generate_decision_records.py",
            "scripts/sync_generated.sh",
            "scripts/internal/generated_scopes.py",
            "scripts/tests/test_decision_records.py",
        ),
    ),
    (
        "references",
        (
            "contracts/1.0.0/schemas/runtime-config.schema.json",
            "contracts/1.0.0/schemas/host-options.schema.json",
            "contracts/1.0.0/errors.json",
            "contracts/1.0.0/fixtures/observability-snapshot.json",
            "contracts/1.0.0/operation-catalog.json",
            "contracts/1.0.0/operations.json",
            "contracts/1.0.0/connector-status.json",
            "contracts/1.0.0/first-party-connector-catalog.json",
            "contracts/1.0.0/sdk-capability-matrix.json",
            "docs/reference/README.md",
            "docs/reference/configuration.md",
            "docs/reference/error-catalog.md",
            "docs/reference/metrics.md",
            "docs/reference/operations.md",
            "docs/reference/status.md",
            "docs/reference/sdk-differences.md",
            "docs/features/18-connectors.md",
            "scripts/internal/generate_reference_docs.py",
            "scripts/internal/render_status.py",
            "scripts/sync_generated.sh",
            "scripts/internal/generated_scopes.py",
            "scripts/tests/test_reference_docs.py",
        ),
    ),
    (
        "feature-guides",
        (
            "docs/features/*.md",
            "scripts/config/feature-guide-slugs.json",
            "scripts/internal/generate_feature_guide_aliases.py",
            "scripts/internal/render_status.py",
            "scripts/sync_generated.sh",
            "scripts/internal/generated_scopes.py",
            "scripts/tests/test_feature_guide_aliases.py",
        ),
    ),
    (
        "protobuf",
        (
            "contracts/1.0.0/proto/*",
            "hosting/code-contracts/proto/*",
            "sdk/rust/protocol-generated/**",
            "transport/proto/*",
            "plugins/host/proto/*",
            "scripts/sync_generated.sh",
            "scripts/internal/generated_scopes.py",
            "scripts/internal/check_api.sh",
            "hosting/src/transport_impl/engine_service.rs",
            "hosting/src/transport_impl/capability_service.rs",
            "hosting/src/transport_impl/connect_json/proto_json.rs",
            "hosting/src/plugin_host/mod.rs",
        ),
    ),
    (
        "execution-status",
        (
            "contracts/1.0.0/schemas/execution-status.schema.json",
            "scripts/internal/generate_execution_status.py",
            "scripts/sync_generated.sh",
            "sdk/rust/src/client/execution_status.generated.rs",
            "sdk/typescript/packages/sdk/src/execution-status.generated.ts",
        ),
    ),
    (
        "package-assets",
        (
            "engine/host-api/src/domain/error/errors.json",
            "sdk/rust/resources/operation-catalog.json",
            "sdk/rust/resources/operations.json",
            "contracts/1.0.0/operation-catalog.json",
            "contracts/1.0.0/errors.json",
            "contracts/1.0.0/fixtures/authoring-parity.json",
            "contracts/1.0.0/fixtures/authoring-structural.json",
            "contracts/1.0.0/fixtures/for-each-combinations.json",
            "contracts/1.0.0/capability-descriptors.json",
            "contracts/1.0.0/proto/flektor_admin_v1.proto",
            "contracts/1.0.0/proto/flektor_engine_v1.proto",
            "contracts/1.0.0/proto/flektor_execution_v1.proto",
            "transport/proto/flektor_capability_v1.proto",
            "transport/proto/flektor_control_v1.proto",
            "transport/proto/flektor_port_bridge_v1.proto",
            "transport/proto/flektor_runtime_control_v1.proto",
            "hosting/code-contracts/proto/flektor_code_v1.proto",
            "contracts/1.0.0/sdk-abi.json",
            "engine/runtime/src/adapters/tests/fixtures/snapshot-view.json",
            "contracts/1.0.0/fixtures/connect-json-mapping.json",
            "contracts/1.0.0/fixtures/control-service-n-1-query-executions.json",
            "contracts/1.0.0/fixtures/worker-protocol.json",
            "contracts/1.0.0/fixtures/deployment-admin-conformance.json",
            "contracts/1.0.0/operations.json",
            "contracts/1.0.0/limits.json",
            "contracts/1.0.0/deployment-profiles.json",
            "contracts/1.0.0/retry-catalog.json",
            "contracts/1.0.0/sdk-capability-matrix.json",
            "contracts/1.0.0/contract-baseline.json",
            "engine/core/resources/**",
            "engine/runtime/resources/**",
            "hosting/proto/**",
            "hosting/code-contracts/sdk-abi.json",
            "hosting/resources/**",
            "scripts/internal/generate_package_assets.py",
            "scripts/sync_generated.sh",
        ),
    ),
)


class ScopeSelectionError(ValueError):
    pass


class ScopeSelector:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root

    def from_git(self) -> tuple[str, ...]:
        paths = set()
        for arguments in (
            ("git", "diff", "--name-only", "HEAD"),
            ("git", "diff", "--name-only", "--cached"),
            ("git", "ls-files", "--others", "--exclude-standard"),
        ):
            result = subprocess.run(
                arguments,
                cwd=self.root,
                check=True,
                capture_output=True,
                text=True,
            )
            paths.update(path for path in result.stdout.splitlines() if path)
        return self.from_paths(paths)

    @classmethod
    def from_paths(cls, paths: Iterable[str]) -> tuple[str, ...]:
        selected = set()
        for path in paths:
            for scope, patterns in SCOPE_RULES:
                if any(fnmatch.fnmatchcase(str(path), pattern) for pattern in patterns):
                    selected.add(scope)
        if "authoring" in selected:
            selected.add("contracts")
        if "operation-catalog" in selected:
            selected.add("contracts")
        if "schemas" in selected:
            selected.add("contracts")
            selected.add("host-options-types")
        if not selected:
            raise ScopeSelectionError(
                "changed paths do not select a generated scope; expected authoring, contracts, operation-catalog, "
                "schemas, admin-catalog, api, dts, cli, host-options-types, execution-status, protobuf, "
                "or expressions"
            )
        return tuple(sorted(selected))

    @staticmethod
    def scope_for_path(path: str) -> str | None:
        for scope, patterns in SCOPE_RULES:
            if any(fnmatch.fnmatchcase(path, pattern) for pattern in patterns):
                return scope
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--changed", action="store_true", required=True)
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    try:
        scopes = ScopeSelector(args.root).from_git()
    except (OSError, subprocess.CalledProcessError, ScopeSelectionError) as error:
        print(str(error), file=sys.stderr)
        return 1
    print(",".join(scopes))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
