import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from hidden_bridges import BridgePolicy, HiddenBridgeScanner, POLICIES


class HiddenBridgeScannerTests(unittest.TestCase):
    def test_new_hidden_bridge_without_a_row_fails_the_check(self):
        # Arrange
        sources = {
            "engine/domain/src/new_bridge.rs": "#[doc(hidden)]\npub mod internal {}\n"
        }
        scanner = HiddenBridgeScanner(Path("."), policies=())

        # Act
        errors = scanner.errors(sources)

        # Assert
        self.assertIn(
            "hidden bridge has no reviewed inventory row: engine/domain/src/new_bridge.rs",
            errors,
        )

    def test_hidden_module_behind_a_multi_line_attribute_is_a_declaration(self):
        # Arrange
        sources = {
            "hosting/src/transport.rs": (
                "#[doc(hidden)]\n"
                "#[allow(\n"
                "    clippy::absolute_paths,\n"
                '    reason = "generated code"\n'
                ")]\n"
                "pub mod protocol_v1 {}\n"
                "fn visible() {}\n"
                "#[allow(\n"
                "    dead_code,\n"
                ")]\n"
                "pub mod visible_v1 {}\n"
            )
        }
        scanner = HiddenBridgeScanner(Path("."), policies=())

        # Act
        declarations = scanner.declarations(sources)

        # Assert
        self.assertEqual(len(declarations), 1)
        self.assertEqual(declarations[0].labels, ("`pub mod protocol_v1`",))

    def test_active_bridge_without_a_declaration_fails_the_check(self):
        # Arrange
        policy = BridgePolicy(
            "engine/domain/src/mod.rs",
            "flektor-domain",
            (),
            "`flektor-domain` owner modules.",
            "Consumers import from owner modules.",
            "Migration candidate.",
        )
        scanner = HiddenBridgeScanner(Path("."), policies=(policy,))

        # Act
        errors = scanner.errors({})

        # Assert
        self.assertEqual(
            errors,
            ["active hidden bridge is missing from source: engine/domain/src/mod.rs"],
        )

    def test_execution_bridge_keeps_its_unmet_retirement_condition(self):
        # Arrange
        policy = next(
            item for item in POLICIES if item.source_path == "sdk/rust/src/engine_core.rs"
        )

        # Act
        condition = policy.retirement_condition

        # Assert
        self.assertIn("execution", condition)
        self.assertIn("source", condition)

    def test_sdk_bridge_consumer_scan_does_not_match_owner_crate_names(self):
        # Arrange
        policy = next(item for item in POLICIES if item.source_path == "sdk/rust/src/lib.rs")
        scanner = HiddenBridgeScanner(Path("."))
        scanner._references = [
            (
                "apps/loopback/src/bin/flektor-engine-host.rs",
                "use flektor_application::operators::BuiltinOperators;",
            ),
            ("apps/cli/src/main.rs", "use flektor_sdk::application::WorkflowApi;"),
        ]

        # Act
        consumers = scanner.consumers(policy)

        # Assert
        self.assertEqual(consumers, ["apps/cli"])


if __name__ == "__main__":
    unittest.main()
