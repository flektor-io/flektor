from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from render_status import StatusRenderer


class StatusRendererTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self._write_sources()

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _write_sources(self) -> None:
        contracts = self.root / "contracts/1.0.0"
        contracts.mkdir(parents=True)
        (contracts / "connector-status.json").write_text(
            json.dumps(
                {
                    "connectors": [
                        {
                            "packageId": "flektor-later",
                            "ring": "incubating",
                            "status": "capability-forwarding",
                            "providerEvidence": ["none"],
                            "documentation": "docs/features/18-later.md",
                        },
                        {
                            "packageId": "flektor-example",
                            "ring": "core",
                            "status": "operational",
                            "providerEvidence": ["local-fake"],
                            "documentation": "docs/features/18-conectores.md",
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )
        (contracts / "first-party-connector-catalog.json").write_text(
            json.dumps(
                {
                    "connectors": [
                        {
                            "packageId": "flektor-example",
                            "operators": ["FLEKTOR.EXAMPLE:RUN"],
                            "effects": {
                                "FLEKTOR.EXAMPLE:RUN": {
                                    "effect": {"class": "idempotent_by_key"},
                                    "effectVariants": {},
                                    "keyPlacement": "effect ledger",
                                    "dedupWindow": "ledger retention",
                                }
                            },
                        }
                    ],
                    "laterCandidates": ["flektor-later"],
                }
            ),
            encoding="utf-8",
        )
        (contracts / "sdk-capability-matrix.json").write_text(
            json.dumps(
                {
                    "rows": [
                        {
                            "id": "workflow-run",
                            "group": "execution",
                            "capability": "start and await workflows",
                            "rust": "required",
                            "typescript": "required",
                            "ring": "core",
                        },
                        {
                            "id": "host-admission",
                            "group": "host",
                            "capability": "pause and drain an in-process Host",
                            "rust": "Rust-only",
                            "typescript": "planned",
                            "ring": "extended",
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )
        slug_config = self.root / "scripts/config/feature-guide-slugs.json"
        slug_config.parent.mkdir(parents=True)
        slug_config.write_text(
            json.dumps({"formatVersion": 1, "legacySlugs": {"18-conectores.md": "18-connectors.md"}}),
            encoding="utf-8",
        )
        feature_doc = self.root / "docs/features/18-connectors.md"
        feature_doc.parent.mkdir(parents=True)
        feature_doc.write_text(
            "# Connectors\n\n"
            "<!-- BEGIN GENERATED CONNECTOR STATUS -->\n"
            "<!-- END GENERATED CONNECTOR STATUS -->\n"
            "\n<!-- BEGIN GENERATED CONNECTOR EFFECTS -->\n"
            "<!-- END GENERATED CONNECTOR EFFECTS -->\n",
            encoding="utf-8",
        )

    def test_status_joins_catalog_and_contracts_in_stable_order(self) -> None:
        # Arrange
        renderer = StatusRenderer(self.root)

        # Act
        connectors = renderer.connectors()
        markdown = renderer.render()

        # Assert
        self.assertEqual(
            [(connector.package_id, connector.catalog) for connector in connectors],
            [("flektor-example", "v1"), ("flektor-later", "later candidate")],
        )
        self.assertLess(markdown.index("flektor-example"), markdown.index("flektor-later"))
        self.assertIn("Provider test evidence", markdown)
        self.assertIn("| `flektor-example` | core | v1 |", markdown)
        self.assertIn("| local-fake |", markdown)
        self.assertIn("`workflow-run` — start and await workflows", markdown)
        self.assertIn("| execution | core | required | required |", markdown)
        self.assertIn("[18-connectors.md](../features/18-connectors.md)", markdown)
        differences = renderer.render_sdk_differences()
        self.assertIn("`host-admission` — pause and drain an in-process Host", differences)
        self.assertIn("| host | extended | Rust-only | planned |", differences)

    def test_write_and_check_detect_drift_for_generated_pages(self) -> None:
        # Arrange
        renderer = StatusRenderer(self.root)

        # Act
        renderer.write()
        initial_errors = renderer.check()
        feature_doc = self.root / "docs/features/18-connectors.md"
        effect_row = (
            "| `FLEKTOR.EXAMPLE:RUN` | — | `idempotent_by_key` | "
            "effect ledger | ledger retention |"
        )
        self.assertIn(effect_row, feature_doc.read_text(encoding="utf-8"))
        (self.root / "docs/reference/status.md").write_text("# stale\n", encoding="utf-8")
        (self.root / "docs/reference/sdk-differences.md").write_text("# stale\n", encoding="utf-8")
        status_errors = renderer.check()
        renderer.write()
        feature_doc.write_text(feature_doc.read_text(encoding="utf-8").replace("operational", "partial"))
        connector_errors = renderer.check()

        # Assert
        self.assertEqual(initial_errors, [])
        self.assertEqual(len(status_errors), 2)
        self.assertEqual(len(connector_errors), 1)

    def test_status_check_requires_one_ordered_marker_pair(self) -> None:
        # Arrange
        renderer = StatusRenderer(self.root)
        renderer.write()
        feature_doc = self.root / "docs/features/18-connectors.md"
        feature_doc.write_text("# Connectors\n", encoding="utf-8")

        # Act
        errors = renderer.check()

        # Assert
        self.assertEqual(errors, ["connector status markers must occur exactly once"])


if __name__ == "__main__":
    unittest.main()
