import json
import tempfile
import unittest
from pathlib import Path

from check_connector_growth import ConnectorGrowthGate, REPOSITORY_ROOT


class ConnectorGrowthGateTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        (self.root / "connectors/existing").mkdir(parents=True)
        self._write_json(
            "contracts/1.0.0/first-party-connector-catalog.json",
            {
                "connectors": [{"packageId": "flektor-existing"}],
                "laterCandidates": [],
                "unsupportedInThisPilot": [],
            },
        )
        self._write_json("scripts/internal/connector-inventory-baseline.json", {"connectors": ["flektor-existing"]})
        self._write_json("scripts/internal/connector-growth-exceptions.json", {"exceptions": []})
        self._write_json(
            "contracts/1.0.0/connector-status.json",
            {"connectors": [{"packageId": "flektor-existing", "status": "capability-forwarding"}]},
        )
        self.gate = ConnectorGrowthGate(self.root)

    def tearDown(self):
        self.temporary_directory.cleanup()

    def test_new_connector_fails_while_forwarding_connectors_exist(self):
        # Arrange
        self._add_connector("new")

        # Act
        violations = self.gate.check()

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("flektor-new", violations[0])
        self.assertIn("flektor-existing", violations[0])

    def test_new_connector_with_a_valid_exception_passes(self):
        # Arrange
        self._add_connector("new")
        self._write_json(
            "scripts/internal/connector-growth-exceptions.json",
            {
                "exceptions": [
                    {
                        "connectorId": "flektor-new",
                        "reason": "Required for the approved connector closure.",
                        "approvedBy": "Connector maintainers",
                        "date": "2026-10-05",
                        "authorizationRef": "https://github.com/flektor-io/flektor/pull/123",
                    }
                ]
            },
        )

        # Act
        violations = self.gate.check()

        # Assert
        self.assertEqual(violations, [])

    def test_incomplete_exception_fails(self):
        # Arrange
        self._add_connector("new")
        self._write_json(
            "scripts/internal/connector-growth-exceptions.json",
            {
                "exceptions": [
                    {
                        "connectorId": "flektor-new",
                        "reason": "Required for the approved connector closure.",
                        "approvedBy": "Connector maintainers",
                        "date": "2026-10-05",
                    }
                ]
            },
        )

        # Act
        violations = self.gate.check()

        # Assert
        self.assertTrue(any("authorizationRef" in violation for violation in violations))
        self.assertTrue(any("new-connectors-blocked" in violation for violation in violations))

    def test_without_forwarding_connectors_the_baseline_must_be_updated_in_the_same_change(self):
        # Arrange
        self._add_connector("new")
        self._write_json(
            "contracts/1.0.0/connector-status.json",
            {"connectors": [{"packageId": "flektor-existing", "status": "operational"}]},
        )

        # Act
        violations = self.gate.check()

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("baseline-must-match-inventory", violations[0])
        self.assertIn("flektor-new", violations[0])

    def test_baseline_matches_the_first_party_catalog(self):
        # Arrange
        gate = ConnectorGrowthGate(REPOSITORY_ROOT)
        catalog = json.loads(
            (REPOSITORY_ROOT / "contracts/1.0.0/first-party-connector-catalog.json").read_text(
                encoding="utf-8"
            )
        )
        catalog_ids = {
            connector["packageId"] for connector in catalog["connectors"]
        } | set(catalog.get("laterCandidates", [])) | set(
            catalog.get("unsupportedInThisPilot", [])
        )

        # Act
        baseline_ids = gate.baseline()

        # Assert
        self.assertEqual(len(baseline_ids), 15)
        self.assertEqual(baseline_ids, catalog_ids)

    def test_policy_is_documented_in_the_three_places(self):
        # Arrange
        connector_readme = (REPOSITORY_ROOT / "connectors/README.md").read_text(encoding="utf-8")
        feature = (REPOSITORY_ROOT / "docs/features/18-connectors.md").read_text(encoding="utf-8")
        contributing = (REPOSITORY_ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
        check_script = (REPOSITORY_ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        # Act
        documented = all(
            "connector growth" in document.lower()
            for document in (connector_readme, feature, contributing)
        )

        # Assert
        self.assertTrue(documented)
        self.assertIn("check_connector_growth.py", connector_readme)
        self.assertIn("check_connector_growth.py", feature)
        self.assertIn("check_connector_growth.py", contributing)
        self.assertIn('run_step "connector growth policy gate"', check_script)

    def test_growth_exceptions_require_maintainer_review(self):
        # Arrange
        codeowners = (REPOSITORY_ROOT / ".github/CODEOWNERS").read_text(encoding="utf-8")

        # Act
        ownership_rule = "scripts/internal/connector-growth-exceptions.json @flektor-io/maintainers"

        # Assert
        self.assertIn(ownership_rule, codeowners)

    def _add_connector(self, connector_name):
        (self.root / f"connectors/{connector_name}").mkdir(parents=True)
        catalog_path = self.root / "contracts/1.0.0/first-party-connector-catalog.json"
        catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
        catalog["unsupportedInThisPilot"].append(f"flektor-{connector_name}")
        catalog_path.write_text(json.dumps(catalog), encoding="utf-8")

    def _write_json(self, relative_path, document):
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
