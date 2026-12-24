import subprocess
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import check_crate_names
import check_layers


ROOT = Path(__file__).resolve().parents[2]


class LayerRulesTests(unittest.TestCase):
    def setUp(self):
        self.rules = check_layers.LayerRules.load(ROOT)

    def test_console_depends_on_contracts_and_host(self):
        # Arrange
        package_path = "apps/console"
        source_path = "apps/console/src/lib.rs"

        # Act
        package_owner = self.rules.owner_for_package(package_path)
        source_owner = self.rules.owner_for_path(source_path)

        # Assert
        self.assertEqual(package_owner, "apps_console")
        self.assertEqual(source_owner, "apps_console")
        self.assertEqual(
            self.rules.layers["apps_console"]["may_depend_on"],
            ["engine_contracts", "hosting"],
        )

    def test_negative_fixtures_cover_core_layer_and_each_connector_boundary(self):
        # Arrange
        sources = {
            "engine/host-api/src/fixtures/runtime.rs": "use crate::core_runtime::Worker;",
            "engine/core/src/application/fixtures/runtime.rs": "use crate::core_runtime::Worker;",
            "engine/runtime/src/adapters/fixtures/connector.rs": "use crate::http::Connector;",
        }
        core_path = "engine/host-api/src/fixtures/connector.rs"
        connector_roots = {
            root: owners[0] if isinstance(owners, list) and len(owners) == 1 else owners
            for root, owner in self.rules.module_roots.items()
            for owners in [owner if isinstance(owner, list) else [owner]]
            if len(owners) == 1 and owners[0] in self.rules.groups["connectors"]
        }
        connector_roots.setdefault("python_connector", "connector_python")
        for root in connector_roots:
            sources[f"{core_path}.{root}"] = f"use crate::{root}::Connector;"
        self.rules.exceptions = {}

        # Act
        edges = self.rules.module_edges(sources)
        undeclared = {
            (edge.source_owner, edge.target_owner) for edge in edges
        }

        # Assert
        self.assertIn(("engine_contracts", "engine_runtime"), undeclared)
        self.assertIn(("engine_core", "engine_runtime"), undeclared)
        self.assertIn(("engine_runtime", "connector_http"), undeclared)
        self.assertEqual(
            {
                target
                for source, target in undeclared
                if source == "engine_contracts" and target.startswith("connector_")
            },
            set(self.rules.groups["connectors"]),
        )

    def test_positive_fixtures_accept_aliases_comments_literals_and_test_only_imports(self):
        # Arrange
        sources = {
            "engine/core/src/application/fixtures/valid.rs": (
                "use crate::{domain as model, contracts as ports};\n"
                "// use crate::core_runtime::Worker;\n"
                'const DOC: &str = "crate::core_runtime::Worker";\n'
                "#[cfg(test)] use crate::core_runtime::Worker;\n"
                "#[cfg(test)] mod tests { use crate::core_runtime::Worker; }\n"
            )
        }
        self.rules.exceptions = {}

        # Act
        errors = self.rules.check(module_sources=sources)

        # Assert
        self.assertEqual(errors, [])

    def test_exception_without_a_matching_dependency_is_rejected(self):
        # Arrange
        rules = check_layers.LayerRules(
            ROOT,
            {
                "layers": {},
                "exceptions": {
                    "stale": {
                        "from": "engine_domain",
                        "to": "engine_runtime",
                        "source_prefix": "engine/domain/src/old.rs",
                    }
                },
            },
        )

        # Act
        errors = rules.check(module_sources={})

        # Assert
        self.assertIn("unused architecture exception: stale", errors)

    def test_adapter_implementation_is_owned_by_runtime(self):
        # Arrange
        path = "engine/runtime/src/adapters/replay/model.rs"

        # Assert
        self.assertEqual(self.rules.owner_for_path(path), "engine_runtime")

    def test_cargo_metadata_edges_use_package_owners_and_named_exceptions(self):
        # Arrange
        packages = [
            {
                "name": "flektor-sdk",
                "manifest_path": str(ROOT / "sdk/rust/Cargo.toml"),
                "dependencies": [],
            },
            {
                "name": "flektor-connector-http",
                "manifest_path": str(ROOT / "connectors/http/Cargo.toml"),
                "dependencies": [{"name": "flektor-plugin-api"}],
            },
            {
                "name": "flektor-provider-http",
                "manifest_path": str(ROOT / "connectors/http/provider/Cargo.toml"),
                "dependencies": [
                    {"name": "flektor-connector-http"},
                    {"name": "flektor-plugin-api"},
                ],
            },
        ]
        self.rules.exceptions = {}

        # Act
        errors = self.rules.check(packages=packages)

        # Assert
        self.assertEqual(errors, [])

    def test_playground_console_exception_is_dev_dependency_only(self):
        # Arrange
        packages = [
            {
                "name": "flektor-app-playground",
                "manifest_path": str(ROOT / "apps/playground/Cargo.toml"),
                "dependencies": [{"name": "flektor-console", "kind": "dev"}],
            },
            {
                "name": "flektor-console",
                "manifest_path": str(ROOT / "apps/console/Cargo.toml"),
                "dependencies": [],
            },
        ]
        self.rules.exceptions = {
            "playground_console_test": {
                "from": "apps",
                "to": "apps_console",
                "source_prefix": "apps/playground",
                "dependency_kind": "dev",
            }
        }

        # Act
        dev_errors = self.rules.check(packages=packages)
        packages[0]["dependencies"][0]["kind"] = None
        production_errors = self.rules.check(packages=packages)

        # Assert
        self.assertEqual(dev_errors, [])
        self.assertTrue(
            any(
                "undeclared dependency apps -> apps_console" in error
                for error in production_errors
            )
        )


class CrateNameTests(unittest.TestCase):
    def test_operation_catalog_exporter_uses_its_fixed_internal_package_name(self):
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        name = catalog.target_name("scripts/operation-catalog")

        self.assertEqual(name, "flektor-operation-catalog-exporter")

    def test_console_binary_uses_its_artifact_name(self):
        # Arrange
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        # Act
        name = catalog.target_name("apps/console")

        # Assert
        self.assertEqual(name, "flektor-console")

    def test_host_http_ingress_uses_its_sdk_adapter_package_name(self):
        # Arrange
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        # Act
        name = catalog.target_name("hosting/ingress-http")

        # Assert
        self.assertEqual(name, "flektor-hosting-ingress-http")

    def test_plugin_contract_owner_uses_its_publication_name(self):
        # Arrange
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        # Act
        name = catalog.target_name("plugins/api")

        # Assert
        self.assertEqual(name, "flektor-plugin-sdk")

    def test_moved_app_test_packages_keep_their_existing_names(self):
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        self.assertEqual(
            catalog.target_name("apps/tests/cluster-tests"),
            "flektor-app-benchmarks-cluster-tests",
        )
        self.assertEqual(
            catalog.target_name("apps/tests/runtime-loom-tests"),
            "flektor-app-benchmarks-runtime-loom-tests",
        )

    def test_contracts_owner_keeps_its_publication_name_at_the_historical_source_path(self):
        catalog = check_crate_names.CrateNameCatalog(ROOT, {})

        self.assertEqual(catalog.target_name("engine/host-api"), "flektor-contracts")

    def test_every_workspace_manifest_has_a_unique_rule_based_target_name(self):
        # Arrange
        catalog = check_crate_names.CrateNameCatalog.load(ROOT)
        packages = catalog.workspace_packages(ROOT)

        # Act
        errors = catalog.check(packages)

        # Assert
        self.assertEqual(errors, [])
        first_party_packages = [
            package
            for package in packages
            if "vendor" not in Path(package["manifest_path"]).parts
        ]
        self.assertEqual(len(catalog.entries), len(first_party_packages))

    def test_duplicate_names_and_routes_are_rejected(self):
        # Arrange
        catalog = check_crate_names.CrateNameCatalog(
            ROOT,
            {
                "one/Cargo.toml": {"path": "connectors/http", "name": "flektor-connector-http"},
                "two/Cargo.toml": {"path": "connectors/http", "name": "flektor-connector-http"},
            },
        )

        # Act
        errors = catalog.check([])

        # Assert
        self.assertTrue(any("duplicate target crate name" in error for error in errors))
        self.assertTrue(any("duplicate target crate route" in error for error in errors))


class RepositoryMapTests(unittest.TestCase):
    def test_each_current_and_target_root_folder_has_an_owner_readme(self):
        # Arrange
        result = subprocess.run(
            ["git", "ls-tree", "-d", "--name-only", "HEAD"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        # GitHub would show a README in `.github` in place of the repository README.
        current = set(result.stdout.splitlines()) - {".github"}
        targets = {
            "apps",
            "architecture",
            "connectors",
            "engine",
            "extensions",
            "hosting",
            "infrastructure",
            "plugins",
            "transport",
        }

        # Act
        missing = [
            name
            for name in sorted(current | targets)
            if not (ROOT / name / "README.md").is_file()
        ]

        # Assert
        self.assertEqual(missing, [])
        for name in current | targets:
            content = (ROOT / name / "README.md").read_text(encoding="utf-8").lower()
            self.assertIn("## owns", content, name)
            self.assertIn("## depends on", content, name)
            self.assertIn("## does not own", content, name)

    def test_build_residue_and_removed_engine_core_directory_are_not_tracked(self):
        # Arrange
        result = subprocess.run(
            ["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True
        )
        tracked = result.stdout.splitlines()
        deleted_result = subprocess.run(
            ["git", "ls-files", "--deleted"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        deleted = set(deleted_result.stdout.splitlines())

        # Act
        residue = [
            path
            for path in tracked
            if path.endswith((".rmeta", ".rlib", ".d"))
            or path.startswith(("target/", "outputs/"))
        ]
        present_residue = [path for path in residue if (ROOT / path).exists()]
        engine_core_paths = [path for path in tracked if path.startswith("src/engine_core/")]

        # Assert
        self.assertEqual(present_residue, [])
        self.assertEqual(set(residue) - deleted, set())
        self.assertEqual(engine_core_paths, [])
        self.assertFalse((ROOT / "src/engine_core").exists())


if __name__ == "__main__":
    unittest.main()
