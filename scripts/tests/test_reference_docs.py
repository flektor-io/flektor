import importlib.util
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).resolve().parents[1] / "internal/generate_reference_docs.py"
SPEC = importlib.util.spec_from_file_location("generate_reference_docs", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class ReferenceDocsTest(unittest.TestCase):
    def test_flatten_properties_resolves_definitions_and_array_items(self):
        schema = {
            "$defs": {
                "settings": {
                    "type": "object",
                    "required": ["enabled"],
                    "properties": {
                        "enabled": {"type": "boolean"},
                        "mode": {"type": "string", "enum": ["safe", "fast"]},
                    },
                }
            },
            "properties": {
                "settings": {"$ref": "#/$defs/settings"},
                "targets": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}},
                    },
                },
            },
        }

        rows = MODULE.flatten_properties(schema, schema)
        by_path = {row[0]: row for row in rows}

        self.assertEqual(by_path["settings.enabled"][1:3], ("boolean", "required"))
        self.assertEqual(by_path["settings.mode"][1], "string")
        self.assertIn("values: safe, fast", by_path["settings.mode"][3])
        self.assertIn("targets[].name", by_path)

    def test_cells_escape_table_delimiters_and_render_empty_values(self):
        self.assertEqual(MODULE.cell("left|right"), "left\\|right")
        self.assertEqual(MODULE.cell([]), "—")
        self.assertEqual(MODULE.cell(False), "no")

    def test_generated_reference_pages_cover_all_canonical_entries(self):
        pages = MODULE.render()
        errors = pages[MODULE.OUTPUTS["errors"]]
        metrics = pages[MODULE.OUTPUTS["metrics"]]
        operations = pages[MODULE.OUTPUTS["operations"]]

        self.assertRegex(errors, r"Entries: \*\*[1-9]\d*\*\*")
        self.assertRegex(metrics, r"Metrics: \*\*[1-9]\d*\*\*")
        self.assertIn("FLEKTOR.HTTP:REQUEST", operations)
        self.assertIn("host.admin_receipt.read", operations)
        self.assertIn("workflow_user", operations)


if __name__ == "__main__":
    unittest.main()
