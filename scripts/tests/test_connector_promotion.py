import unittest
from pathlib import Path

import yaml

import check_connector_promotion


class ConnectorPromotionTests(unittest.TestCase):
    def test_promotion_matrix_covers_the_published_catalog(self):
        # Arrange
        entries = check_connector_promotion.matrix()

        # Act
        package_ids = [entry["packageId"] for entry in entries]

        # Assert
        self.assertEqual(len(package_ids), 15)
        self.assertEqual(len(package_ids), len(set(package_ids)))

    def test_publication_consent_matches_versioned_connector_contract(self):
        # Arrange
        root = Path(check_connector_promotion.__file__).resolve().parents[2]
        catalog = check_connector_promotion.load_json(
            root / "contracts/1.0.0/first-party-connector-catalog.json"
        )
        publication = check_connector_promotion.load_json(
            root / "plugins/manager/publication-catalog.json"
        )
        publication["packages"][0]["permissions"]["network"].append(
            "unreviewed:network.access"
        )

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "do not match the versioned connector contract"):
            check_connector_promotion.validate_permission_catalog(catalog, publication)

    def test_nightly_campaign_runs_services_and_archives_each_result(self):
        # Arrange
        root = Path(check_connector_promotion.__file__).resolve().parents[2]
        workflow = yaml.safe_load((root / ".github/workflows/connector-promotion.yml").read_text())

        # Act
        triggers = workflow[True]
        job = workflow["jobs"]["promotion"]
        step_uses = [step.get("uses", "") for step in job["steps"]]

        # Assert
        self.assertIn("schedule", triggers)
        self.assertIn("workflow_dispatch", triggers)
        self.assertEqual(job["env"]["FLEKTOR_TEST_SERVICES"], "1")
        self.assertIn("actions/upload-artifact@043fb46d1a93c77aae656e7c1c64a875d1fc6a0a", step_uses)
        upload = next(
            step
            for step in job["steps"]
            if step.get("uses") == "actions/upload-artifact@043fb46d1a93c77aae656e7c1c64a875d1fc6a0a"
        )
        self.assertEqual(upload["with"]["retention-days"], 90)


if __name__ == "__main__":
    unittest.main()
