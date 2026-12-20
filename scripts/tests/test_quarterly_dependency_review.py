import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]


class QuarterlyDependencyReviewTests(unittest.TestCase):
    def test_quarterly_workflow_reports_duplicates_and_opens_one_issue_per_quarter(self):
        # Arrange
        path = ROOT / ".github/workflows/dependency-duplicates.yml"
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        content = path.read_text(encoding="utf-8")
        review = workflow["jobs"]["review"]
        commands = "\n".join(step.get("run", "") for step in review["steps"])

        # Act
        steps_upload_report = any(
            step.get("uses") == "actions/upload-artifact@043fb46d1a93c77aae656e7c1c64a875d1fc6a0a"
            for step in review["steps"]
        )
        creates_or_updates_issue = "gh issue create" in commands and "gh issue comment" in commands
        report_has_both_measurements = "cargo tree -d --locked" in commands and "measure_heavy_dependencies.sh" in commands

        # Assert
        triggers = workflow.get("on", workflow.get(True))
        self.assertEqual(triggers["schedule"][0]["cron"], "0 6 1 */3 *")
        self.assertTrue(steps_upload_report)
        self.assertTrue(creates_or_updates_issue)
        self.assertTrue(report_has_both_measurements)
        self.assertIn("gh issue list", commands)
        self.assertNotIn("cargo update", content)


if __name__ == "__main__":
    unittest.main()
