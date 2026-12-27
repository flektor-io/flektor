import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]


class DependabotConfigTests(unittest.TestCase):
    def test_covers_all_ecosystems_with_monthly_updates_and_groups(self):
        # Arrange
        config = yaml.safe_load((ROOT / ".github/dependabot.yml").read_text(encoding="utf-8"))
        expected = {
            ("cargo", "/"),
            ("bun", "/apps/console/web"),
            ("bun", "/sdk/typescript"),
            ("github-actions", "/"),
            ("docker", "/"),
            ("docker", "/.devcontainer"),
            ("docker", "/apps/benchmarks"),
            ("docker", "/examples/deployment/typescript-service"),
        }

        # Act
        updates = config["updates"]
        actual = {(item["package-ecosystem"], item["directory"]) for item in updates}
        monthly = all(item["schedule"]["interval"] == "monthly" for item in updates)
        grouped = all("all-minor-patch" in item["groups"] for item in updates)

        # Assert
        self.assertEqual(config["version"], 2)
        self.assertEqual(actual, expected)
        self.assertTrue(monthly)
        self.assertTrue(grouped)
        self.assertTrue(all(item["open-pull-requests-limit"] == 1 for item in updates))

    def test_security_sensitive_cargo_updates_have_separate_groups(self):
        # Arrange
        config = yaml.safe_load((ROOT / ".github/dependabot.yml").read_text(encoding="utf-8"))
        cargo = next(item for item in config["updates"] if item["package-ecosystem"] == "cargo")
        expected_packages = {
            "wasmtime",
            "rustls",
            "ring",
            "aws-lc-rs",
            "sqlx",
            "openssl-src",
            "rdkafka-sys",
        }

        # Act
        groups = cargo["groups"]
        version_priority = groups["security-priority"]
        security_priority = groups["security-priority-alerts"]

        # Assert
        self.assertEqual(set(version_priority["patterns"]), expected_packages)
        self.assertEqual(version_priority["applies-to"], "version-updates")
        self.assertEqual(security_priority["patterns"], ["*"])
        self.assertEqual(security_priority["applies-to"], "security-updates")
        self.assertEqual(set(groups["all-minor-patch"]["exclude-patterns"]), expected_packages)

    def test_dependabot_pull_requests_run_existing_checks_and_receive_priority_labels(self):
        # Arrange
        workflow = (ROOT / ".github/workflows/dependabot-priority-label.yml").read_text(encoding="utf-8")
        ci_workflow = (ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8")

        # Act
        safe_actor_gate = "github.event.pull_request.user.login == 'dependabot[bot]'" in workflow
        label_write_permission = "issues: write" in workflow and "pull-requests: write" in workflow
        existing_pr_checks_run = "pull_request:" in ci_workflow

        # Assert
        self.assertTrue(safe_actor_gate)
        self.assertTrue(label_write_permission)
        self.assertIn("security-priority", workflow)
        self.assertTrue(existing_pr_checks_run)


if __name__ == "__main__":
    unittest.main()
