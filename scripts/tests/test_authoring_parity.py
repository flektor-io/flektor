#!/usr/bin/env python3

from __future__ import annotations

import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "contracts" / "1.0.0" / "fixtures"
ERRORS = ROOT / "contracts" / "1.0.0" / "errors.json"


class AuthoringParityTests(unittest.TestCase):
    def test_json_and_yaml_fixtures_share_identity_fields(self) -> None:
        # Arrange
        json_document = json.loads((FIXTURES / "authoring-parity.json").read_text(encoding="utf-8"))
        yaml_text = (FIXTURES / "authoring-parity.yaml").read_text(encoding="utf-8")

        # Act
        yaml_id = None
        for line in yaml_text.splitlines():
            stripped = line.strip()
            if stripped.startswith("id:"):
                yaml_id = stripped.split(":", 1)[1].strip().strip('"')
                break

        # Assert
        self.assertEqual(json_document["apiVersion"], "1.0.42")
        self.assertIn('apiVersion: "1.0.42"', yaml_text)
        self.assertEqual(json_document["workflow"]["id"], "orders")
        self.assertEqual(yaml_id, "orders")
        self.assertIn("FLEKTOR.S3:GET", yaml_text)
        self.assertEqual(json_document["nodes"][0]["operation"], "FLEKTOR.S3:GET")

    def test_missing_diagnostics_use_stable_codes(self) -> None:
        # Arrange
        fixture = json.loads((FIXTURES / "missing-diagnostics.json").read_text(encoding="utf-8"))
        catalog = {
            item["code"] for item in json.loads(ERRORS.read_text(encoding="utf-8"))["errors"]
        }

        # Act
        codes = {case["code"] for case in fixture["cases"]}

        # Assert
        self.assertEqual(codes, {"OPERATOR_UNAVAILABLE", "CAPABILITY_UNAVAILABLE"})
        self.assertTrue(codes <= catalog)

    def test_unknown_field_fixture_is_not_a_valid_authoring_document(self) -> None:
        # Arrange
        document = json.loads((FIXTURES / "unknown-field.json").read_text(encoding="utf-8"))

        # Act
        unexpected = document["nodes"][0].get("unexpected")

        # Assert
        self.assertEqual(document["apiVersion"], "1.0.0")
        self.assertIs(unexpected, True)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
