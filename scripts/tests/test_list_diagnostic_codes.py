import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from list_diagnostic_codes import DiagnosticCodeInventory


class DiagnosticCodeInventoryTests(unittest.TestCase):
    def test_every_graph_authoring_code_has_remediation_and_location_policy(self):
        # Arrange
        inventory = DiagnosticCodeInventory()

        # Act
        errors = inventory.validate()
        source_codes = inventory.emitted_codes()
        suggestion_codes = inventory.suggestions()

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(len(source_codes), 95)
        self.assertEqual(source_codes, suggestion_codes)


if __name__ == "__main__":
    unittest.main()
