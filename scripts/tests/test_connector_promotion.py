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

    def test_manual_campaign_runs_services_and_archives_each_result(self):
        # Arrange
        root = Path(check_connector_promotion.__file__).resolve().parents[2]
        workflow = yaml.safe_load((root / ".github/workflows/connector-promotion.yml").read_text())

        # Act
        triggers = workflow[True]
        job = workflow["jobs"]["promotion"]
        step_uses = [step.get("uses", "") for step in job["steps"]]

        # Assert
        self.assertEqual(set(triggers), {"workflow_dispatch"})
        self.assertEqual(job["env"]["FLEKTOR_TEST_SERVICES"], "1")
        self.assertTrue(any(uses.startswith("actions/upload-artifact@") for uses in step_uses))
        upload = next(
            step
            for step in job["steps"]
            if step.get("uses", "").startswith("actions/upload-artifact@")
        )
        self.assertEqual(upload["with"]["retention-days"], 90)

    def test_selection_is_checked_before_a_cluster_is_provisioned(self):
        # Arrange
        root = Path(check_connector_promotion.__file__).resolve().parents[2]
        workflow = yaml.safe_load((root / ".github/workflows/connector-promotion.yml").read_text())
        steps = workflow["jobs"]["promotion"]["steps"]

        # Act
        commands = [step.get("run", "") for step in steps]
        discovery = next(i for i, run in enumerate(commands) if "connector_promotion.py discover" in run)
        cluster = next(i for i, run in enumerate(commands) if "kind create cluster" in run)
        campaign = next(i for i, run in enumerate(commands) if "connector_promotion.py run" in run)

        # Assert
        self.assertLess(discovery, cluster)
        self.assertLess(cluster, campaign)

    def test_both_messaging_targets_are_declared(self):
        # Arrange / Act
        messaging = next(
            entry
            for entry in check_connector_promotion.matrix()
            if entry["packageId"] == "flektor-messaging"
        )

        # Assert
        self.assertEqual(messaging["testTarget"], "kafka_conformance")
        self.assertEqual(messaging["additionalTestTargets"], ["promotion"])


if __name__ == "__main__":
    unittest.main()
