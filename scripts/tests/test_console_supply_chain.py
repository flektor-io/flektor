import tempfile
import unittest
import json
from pathlib import Path

from generate_console_supply_chain import ConsoleSupplyChain


class ConsoleSupplyChainTests(unittest.TestCase):
    def test_cargo_inventory_follows_runtime_edges_and_omits_dev_edges(self):
        # Arrange
        tree = "\n".join(
            [
                "0flektor-console v1.0.0 (/repo/apps/console)|MIT",
                "1runtime v1.2.0 (registry+https://example.invalid)|MIT",
                "2transitive v2.0.0 (registry+https://example.invalid)|Apache-2.0",
            ]
        )
        generator = ConsoleSupplyChain()

        # Act
        root, components, edges = generator._cargo_graph_from_tree(tree)

        # Assert
        self.assertEqual(root["name"], "flektor-console")
        self.assertEqual({component["name"] for component in components.values()}, {"runtime", "transitive"})
        self.assertEqual(edges[root["bom-ref"]], {"pkg:cargo/runtime@1.2.0"})
        self.assertEqual(edges["pkg:cargo/runtime@1.2.0"], {"pkg:cargo/transitive@2.0.0"})

    def test_notice_inventory_excludes_first_party_workspace_packages(self):
        # Arrange
        tree = "\n".join(
            [
                "0flektor-console v1.0.0 (/repo/apps/console)|MIT",
                "1flektor-host v1.0.0 (/repo/hosting)|MIT",
                "2tokio v1.45.0 (registry+https://example.invalid)|MIT",
            ]
        )
        generator = ConsoleSupplyChain()
        _, components, _ = generator._cargo_graph_from_tree(tree)
        workspace_packages = {"flektor-console", "flektor-host"}

        # Act
        expected_external = generator._third_party_cargo_inventory(components, workspace_packages)

        # Assert
        self.assertEqual(expected_external, {("tokio", "1.45.0")})

    def test_web_inventory_uses_the_locked_runtime_dependency_graph(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            repository_root = Path(temporary)
            web_root = repository_root / "apps/console/web"
            package_root = web_root / "node_modules/preact"
            package_root.mkdir(parents=True)
            (package_root / "package.json").write_text(
                '{"name":"preact","version":"11.0.1","license":"MIT"}', encoding="utf-8"
            )
            lock = {
                "workspaces": {"": {"dependencies": {"preact": "11.0.1"}}},
                "packages": {"preact": ["preact@11.0.1", "", {}]},
            }
            generator = ConsoleSupplyChain(repository_root)

            # Act
            components, edges, roots = generator._web_graph(lock)

            # Assert
            self.assertEqual(roots, ["pkg:npm/preact@11.0.1"])
            self.assertEqual(components[roots[0]]["licenses"], [{"expression": "MIT"}])
            self.assertEqual(edges[roots[0]], set())

    def test_installed_development_tools_are_checked_against_license_policy(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            repository_root = Path(temporary)
            web_root = repository_root / "apps/console/web"
            tool_root = web_root / "node_modules/vite"
            tool_root.mkdir(parents=True)
            (repository_root / "deny.toml").write_text(
                '[licenses]\nallow = ["MIT"]\n', encoding="utf-8"
            )
            (tool_root / "package.json").write_text(
                json.dumps({"name": "vite", "version": "7.3.7", "license": "MPL-2.0"}),
                encoding="utf-8",
            )
            lock = {"packages": {"vite": ["vite@7.3.7", "", {}]}}
            generator = ConsoleSupplyChain(repository_root)

            # Act / Assert
            with self.assertRaisesRegex(ValueError, "installed web dependency vite 7.3.7"):
                generator._validate_installed_web_licenses(lock)


if __name__ == "__main__":
    unittest.main()
