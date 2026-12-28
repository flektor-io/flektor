from __future__ import annotations

import unittest
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ReleaseLicenseWorkflowTests(unittest.TestCase):
    @classmethod
    def workflow(cls) -> dict:
        workflow_path = REPOSITORY_ROOT / ".github/workflows/release.yml"
        return yaml.safe_load(workflow_path.read_text(encoding="utf-8"))

    def test_release_audits_and_includes_the_license_report_in_the_signed_inventory(self) -> None:
        # Arrange
        jobs = self.workflow()["jobs"]
        supply_chain = jobs["supply-chain"]
        publish_report = jobs["publish-audit-report"]
        audit_steps = [
            step for step in supply_chain["steps"]
            if "check_licenses_ecosystems.py" in step.get("run", "")
        ]
        report_uploads = [
            step for step in supply_chain["steps"]
            if step.get("with", {}).get("name") == "release-license-report"
        ]
        report_downloads = [
            step for step in publish_report["steps"]
            if step.get("with", {}).get("name") == "release-license-report"
        ]
        inventory_steps = [
            step for step in supply_chain["steps"]
            if "license-report.json" in step.get("run", "")
            and "release-artifacts" in step.get("run", "")
        ]
        publish_commands = "\n".join(step.get("run", "") for step in publish_report["steps"])
        publish_assets = self.workflow()["jobs"]["publish-release-assets"]
        asset_steps = publish_assets["steps"]
        asset_commands = "\n".join(step.get("run", "") for step in asset_steps)

        # Act
        waits_for_audit = "supply-chain" in publish_report["needs"]
        attaches_report = "target/release-artifacts/license-report.json" in inventory_steps[0]["run"]
        inventory_upload = next(
            (step for step in asset_steps if step.get("name") == "Upload signed inventory without replacing existing release assets"),
            None,
        )
        inventory_is_published = (
            inventory_upload is not None
            and 'gh release upload "$RELEASE_TAG" "${upload_assets[@]}"' in inventory_upload["run"]
            and "Existing release asset differs from the validated candidate" in inventory_upload["run"]
        )
        notes_include_audit = 'gh release edit "$RELEASE_TAG" --notes-file' in publish_commands

        # Assert
        self.assertEqual(len(audit_steps), 1)
        self.assertEqual(len(report_uploads), 1)
        self.assertEqual(report_uploads[0]["with"]["path"], "target/supply-chain/license-report.json")
        self.assertEqual(len(report_downloads), 1)
        self.assertEqual(len(inventory_steps), 1)
        self.assertTrue(waits_for_audit)
        self.assertTrue(attaches_report)
        self.assertTrue(inventory_is_published)
        self.assertTrue(notes_include_audit)


if __name__ == "__main__":
    unittest.main()
