import json
import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT.parent / "contracts/1.0.0/first-party-connector-catalog.json"
FIXTURES = ROOT.parent / "contracts/1.0.0/fixtures"


class FirstPartyCatalogTests(unittest.TestCase):
    def test_inventory_has_fifteen_unique_v1_connectors(self):
        # Arrange
        root = ROOT.parent
        inventory = (root / "docs/features/18-connectors.md").read_text()
        catalog = json.loads(CATALOG.read_text())
        published = catalog["connectors"]

        # Act
        package_ids = [item["packageId"] for item in published]

        # Assert
        self.assertEqual(len(package_ids), 15)
        self.assertEqual(len(set(package_ids)), 15)
        self.assertEqual(len(published), 15)
        self.assertEqual(catalog["status"], "v1")
        self.assertEqual(
            catalog.get("unsupportedInThisPilot", []),
            [],
        )
        expected_minimums = {
            "docker-engine-api": "1.41",
            "kubernetes-api": "1.33.1",
            "ssh-server": "SSH-2.0",
            "redis": "7.4",
            "postgresql": "17",
            "kafka-broker": "3.8.0",
        }
        for item in published:
            self.assertIn(f"`{item['packageId']}`", inventory)
            requirements = item["environmentRequirements"]
            self.assertTrue(requirements["supportedOperatingSystems"])
            for service in requirements["services"]:
                self.assertEqual(
                    service.get("minimumVersion"), expected_minimums[service["name"]]
                )
            self.assertEqual(
                set(requirements["supportedOperatingSystems"]),
                {
                    "flektor-shell": {"linux"},
                    "flektor-docker": {"linux", "macos"},
                }.get(item["packageId"], {"linux", "macos", "windows"}),
            )

    def test_pilot_identities_and_language_neutral_document(self):
        # Arrange
        catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
        document = json.loads((FIXTURES / "connector-pilot.json").read_text(encoding="utf-8"))
        yaml_document = yaml.safe_load((FIXTURES / "connector-pilot.yaml").read_text(encoding="utf-8"))
        expected = {
            "flektor-http": ("flektor.http", ("FLEKTOR.HTTP:REQUEST", "FLEKTOR.HTTP:GRAPHQL")),
            "flektor-s3": ("flektor.s3", ("FLEKTOR.S3:GET", "FLEKTOR.S3:PUT")),
            "flektor-sql": ("flektor.sql", ("FLEKTOR.SQL:QUERY", "FLEKTOR.SQL:EXECUTE", "FLEKTOR.SQL:BATCH")),
            "flektor-shell": ("flektor.shell", ("FLEKTOR.SHELL:RUN",)),
            "flektor-docker": ("flektor.docker", ("FLEKTOR.DOCKER:RUN",)),
            "flektor-kubernetes": ("flektor.kubernetes", ("FLEKTOR.KUBERNETES:RUN",)),
            "flektor-ssh": ("flektor.ssh", ("FLEKTOR.SSH:RUN", "FLEKTOR.SSH:SFTP")),
            "flektor-python": ("flektor.python", ("FLEKTOR.PYTHON:RUN",)),
            "flektor-dataframe": ("flektor.data", ("FLEKTOR.DATA:FRAME",)),
            "flektor-data-validation": ("flektor.data", ("FLEKTOR.DATA:VALIDATE",)),
            "flektor-decision-table": ("flektor.asset", ("FLEKTOR.ASSET:DECISION_TABLE",)),
            "flektor-reconcile": ("flektor.reconcile", ("FLEKTOR.RECONCILE:COMPARE",)),
            "flektor-messaging": ("flektor.messaging", ("FLEKTOR.MESSAGING:PUBLISH", "FLEKTOR.MESSAGING:PUBLISH_BATCH", "FLEKTOR.MESSAGING:CONSUME_WINDOW", "FLEKTOR.MESSAGING:ACK")),
            "flektor-cache": ("flektor.cache", ("FLEKTOR.CACHE:OPERATION",)),
            "flektor-data-plane": ("flektor.data_plane", ("FLEKTOR.DATA_PLANE:QUALITY", "FLEKTOR.DATA_PLANE:LOAD", "FLEKTOR.DATA_PLANE:CDC_WINDOW")),
        }

        # Act
        by_package = {item["packageId"]: item for item in catalog["connectors"]}

        # Assert
        self.assertEqual(set(by_package), set(expected))
        self.assertEqual(catalog["status"], "v1")
        self.assertEqual(catalog["laterCandidates"], [])
        self.assertEqual(
            catalog.get("unsupportedInThisPilot", []),
            [],
        )
        for package_id, (namespace, operators) in expected.items():
            item = by_package[package_id]
            self.assertEqual(item["namespace"], namespace)
            self.assertEqual(tuple(item["operators"]), operators)
            self.assertTrue((ROOT.parent / item["source"]).is_dir(), package_id)
            if item["provider"] is not None:
                self.assertTrue((ROOT.parent / item["provider"]).is_dir(), item["provider"])
            self.assertNotEqual(item["packageId"], item["namespace"])
        self.assertEqual(
            by_package["flektor-data-validation"]["provider"],
            "connectors/data-validation/provider",
        )
        self.assertEqual(by_package["flektor-http"]["provider"], "connectors/http/provider")
        self.assertEqual(by_package["flektor-s3"]["provider"], "connectors/s3/provider")
        self.assertEqual(document["nodes"][0]["operation"], "FLEKTOR.DATA:VALIDATE")
        self.assertEqual(yaml_document["workflow"]["id"], document["workflow"]["id"])
        self.assertNotIn("aws", json.dumps(document))
        self.assertEqual(
            by_package["flektor-decision-table"]["provider"],
            "connectors/decision-table/provider",
        )
        self.assertEqual(
            by_package["flektor-reconcile"]["provider"],
            "connectors/reconcile/provider",
        )
        self.assertEqual(
            by_package["flektor-decision-table"]["execution"],
            ["in-process", "sidecar"],
        )
        self.assertEqual(set(by_package), set(expected))
