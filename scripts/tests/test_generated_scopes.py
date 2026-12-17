import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from generated_scopes import ScopeSelector


class GeneratedScopeTests(unittest.TestCase):
    def test_obsolete_sdk_protobuf_copy_selects_its_cleanup_scope(self):
        self.assertEqual(
            ScopeSelector.scope_for_path("sdk/rust/protocol-generated/engine.rs"),
            "protobuf",
        )

    def test_operation_catalog_source_selects_its_scope_and_contract_bundle(self):
        self.assertEqual(
            ScopeSelector.from_paths(
                ("scripts/internal/generate_operation_catalog.py",)
            ),
            ("contracts", "operation-catalog"),
        )
        self.assertEqual(
            ScopeSelector.scope_for_path("scripts/operation-catalog/src/main.rs"),
            "operation-catalog",
        )

    def test_closed_rfc_and_reference_outputs_select_their_generators(self):
        self.assertEqual(
            ScopeSelector.scope_for_path("docs/RFC/RFC-API-00-evolvable-public-surface.md"),
            "decision-records",
        )
        self.assertEqual(
            ScopeSelector.scope_for_path("docs/reference/error-catalog.md"),
            "references",
        )
        self.assertEqual(
            ScopeSelector.scope_for_path("docs/features/README.md"),
            "feature-guides",
        )


if __name__ == "__main__":
    unittest.main()
