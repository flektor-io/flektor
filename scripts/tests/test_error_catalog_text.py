from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from check_error_catalog_text import CatalogTextLint, SdkMessageBranchLint


class CatalogTextLintTests(unittest.TestCase):
    def test_rejects_generic_descriptions_bad_lengths_and_user_values(self):
        # Arrange
        catalog = {"components": {"errors": {"errors": [{
            "scope": "engine",
            "code": "SAMPLE",
            "category": "validation",
            "description": "The engine reported invalid input.",
            "recommendedAction": "Send the request to person@example.com after review.",
        }]}}}

        # Act
        findings = CatalogTextLint().lint(catalog)
        messages = [finding.message for finding in findings]

        # Assert
        self.assertTrue(any("generic template" in message for message in messages))
        self.assertTrue(any("40 through 240" in message for message in messages))
        self.assertTrue(any("user value" in message for message in messages))

    def test_rejects_actions_repeated_over_threshold_or_across_families(self):
        # Arrange
        entries = [
            {"scope": "engine", "category": "validation", "code": f"INPUT_{index}",
             "description": "The input field is missing from the validated request object.",
             "recommendedAction": "Review the request object and correct the invalid input before retrying."}
            for index in range(7)
        ]
        entries.append({
            "scope": "sdk",
            "category": "validation",
            "code": "SDK_INPUT",
            "description": "The SDK request object is missing a required input value.",
            "recommendedAction": "Review the request object and correct the invalid input before retrying.",
        })

        # Act
        findings = CatalogTextLint().lint({"components": {"errors": {"errors": entries}}})
        messages = [finding.message for finding in findings]

        # Assert
        self.assertTrue(any("crosses declared" in message for message in messages))
        self.assertTrue(any("repeats an action 7 times" in message for message in messages))

    def test_message_branch_scanner_detects_semantic_text_checks(self):
        # Arrange
        scanner = SdkMessageBranchLint(ROOT)

        # Act
        findings = [
            line
            for line in (
                "if error.message.contains(\"timeout\") { retry(); }",
                "return failure.message == \"temporary\";",
                "const stable = error.code === \"NODE_TIMEOUT\";",
            )
            if scanner.matches(line)
        ]

        # Assert
        self.assertEqual(len(findings), 2)

    def test_message_branch_scanner_ignores_type_checks_of_the_message_field(self):
        # Arrange
        scanner = SdkMessageBranchLint(ROOT)

        # Act
        type_check = scanner.matches("    typeof response.error.message !== 'string'")
        text_check = scanner.matches("    response.error.message !== 'string'")

        # Assert
        self.assertFalse(type_check)
        self.assertTrue(text_check)

    def test_preserves_stable_fields_for_baseline_entries_and_accepts_additions(self):
        # Arrange
        catalog = {"components": {"errors": {"errors": [
            {"scope": "engine", "code": "EXISTING", "category": "timeout", "retryable": True,
             "terminal": False, "pausable": False, "since": {"major": 1, "minor": 0},
             "description": "The execution deadline elapsed while the engine waited for its node.",
             "recommendedAction": "Inspect the execution deadline and node health before retrying."},
            {"scope": "engine", "code": "ADDED", "category": "unavailable", "retryable": False,
             "terminal": True, "pausable": False, "since": {"major": 1, "minor": 0},
             "description": "The plugin sidecar cannot meet this platform's declared trust policy.",
             "recommendedAction": "Use a verified package or a platform with the required enforcement."},
        ]}}}
        baseline = {"errors": [{
            "scope": "engine", "code": "EXISTING", "category": "timeout", "retryable": True,
            "terminal": False, "pausable": False, "since": {"major": 1, "minor": 0},
        }]}

        # Act
        findings = CatalogTextLint().lint(catalog, baseline)

        # Assert
        self.assertEqual(findings, [])

    def test_current_catalog_has_specific_text_for_catalog_code(self):
        # Arrange
        catalog = json.loads((ROOT / "contracts/1.0.0/contract.json").read_text(encoding="utf-8"))
        baseline = json.loads((ROOT / "contracts/1.0.0/contract-baseline.json").read_text(encoding="utf-8"))
        entries = catalog["components"]["errors"]["errors"]

        # Act
        code = next((entry for entry in entries if entry["code"] == "PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED"), None)
        findings = CatalogTextLint().lint(catalog, baseline)

        # Assert
        self.assertIsNotNone(code)
        self.assertTrue(code["description"] and code["recommendedAction"])
        self.assertEqual(findings, [])

    def test_sdk_error_projection_does_not_branch_on_message_text(self):
        # Arrange
        lint = SdkMessageBranchLint(ROOT)

        # Act
        findings = lint.scan()

        # Assert
        self.assertEqual(findings, [])

    def test_language_policy_documents_english_catalog_and_no_wire_localization(self):
        # Arrange
        feature = (ROOT / "docs/features/10-errors-failures-and-classification.md").read_text(encoding="utf-8")
        index = (ROOT / "docs/features/README.md").read_text(encoding="utf-8")

        # Act
        documents = f"{feature}\n{index}".lower()

        # Assert
        self.assertIn("english", documents)
        self.assertIn("localization", documents)

    def test_each_sdk_readme_documents_stable_and_unstable_error_fields(self):
        # Arrange
        readmes = (
            ROOT / "sdk/rust/src/README.md",
            ROOT / "sdk/typescript/README.md",
        )
        stable_fields = ("scope", "code", "category", "retryable", "terminal", "pausable", "details")
        unstable_fields = ("message", "description", "recommendedAction")

        # Act
        documents = [path.read_text(encoding="utf-8").lower() for path in readmes]

        # Assert
        for document in documents:
            for field in (*stable_fields, *unstable_fields, "english", "localization", "wire contract"):
                self.assertIn(field.lower(), document)


if __name__ == "__main__":
    unittest.main()
