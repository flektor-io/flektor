from __future__ import annotations

import json
import re
import tempfile
import unittest
from pathlib import Path

import yaml

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_release_placeholders import ReleasePlaceholderChecker


ROOT = Path(__file__).resolve().parents[2]


class GovernanceDocumentationTests(unittest.TestCase):
    def test_required_governance_files_exist_and_are_linked_from_the_readme(self) -> None:
        # Arrange
        required_paths = (
            "CONTRIBUTING.md",
            "SECURITY.md",
            "CHANGELOG.md",
            "RELEASE.md",
            ".github/PULL_REQUEST_TEMPLATE.md",
            ".github/ISSUE_TEMPLATE/bug.yml",
            ".github/ISSUE_TEMPLATE/feature.yml",
            ".github/ISSUE_TEMPLATE/config.yml",
        )
        readme = (ROOT / "README.md").read_text(encoding="utf-8")

        # Act
        missing = [path for path in required_paths if not (ROOT / path).is_file()]
        unlinked = [path for path in required_paths if f"]({path})" not in readme]

        # Assert
        self.assertEqual(missing, [])
        self.assertEqual(unlinked, [])

    def test_issue_forms_parse_and_security_reporting_is_kept_private(self) -> None:
        # Arrange
        bug_form = yaml.load(
            (ROOT / ".github/ISSUE_TEMPLATE/bug.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )
        feature_form = yaml.load(
            (ROOT / ".github/ISSUE_TEMPLATE/feature.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )
        issue_config = yaml.load(
            (ROOT / ".github/ISSUE_TEMPLATE/config.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )

        # Act
        public_bug_warning = bug_form["body"][0]["attributes"]["value"]
        security_contact = issue_config["contact_links"][0]

        # Assert
        self.assertEqual(bug_form["name"], "Bug report")
        self.assertEqual(feature_form["name"], "Feature request")
        self.assertEqual(issue_config["blank_issues_enabled"], "false")
        self.assertIn("private", public_bug_warning)
        self.assertTrue(security_contact["url"].endswith("/main/SECURITY.md"))
        policy = (ROOT / "SECURITY.md").read_text(encoding="utf-8")
        self.assertIn("security/advisories/new", policy)
        self.assertNotIn("This repository is private", policy)
        package = json.loads((ROOT / "sdk/typescript/packages/sdk/package.json").read_text(encoding="utf-8"))
        self.assertIn("mailto:" + package["bugs"]["email"], policy)

    def test_product_readme_takes_precedence_over_internal_notes(self) -> None:
        self.assertFalse(any(path.name.lower().startswith("readme") for path in (ROOT / ".github").iterdir()))
        self.assertTrue((ROOT / ".github/WORKFLOWS.md").is_file())
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertLess(readme.index("Bun"), readme.index("Node.js"))
        self.assertIn("npm install @flektor-io/sdk", readme)
        self.assertIn("cargo add flektor-sdk", readme)

    def test_release_requires_fallback_even_when_github_is_configured(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "SECURITY.md"
            path.write_text("Use GitHub private reporting.", encoding="utf-8")
            self.assertTrue(ReleasePlaceholderChecker(path).errors(for_release=True))

    def test_contribution_guide_and_pull_request_template_cover_the_required_flow(self) -> None:
        # Arrange
        contribution = (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
        pull_request = (ROOT / ".github/PULL_REQUEST_TEMPLATE.md").read_text(encoding="utf-8")

        # Act
        guide_requirements = (
            "Fork the repository",
            "./scripts/check.sh",
            "git commit -s",
            "type(scope): summary",
            "compatibility rules",
            "SECURITY.md",
        )
        template_requirements = (
            "Summary",
            "Public API and contract impact",
            "serialized format",
            "Validation",
            "Signed-off-by",
        )
        missing = [
            requirement
            for requirement in guide_requirements
            if requirement not in contribution
        ] + [
            requirement
            for requirement in template_requirements
            if requirement not in pull_request
        ]

        # Assert
        self.assertEqual(missing, [])

    def test_license_holder_and_contribution_terms_are_declared(self) -> None:
        # Arrange
        license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
        contribution = (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")

        # Act
        holder_is_declared = "Copyright (c) 2026 Flektor contributors" in license_text
        dco_is_documented = all(
            term in contribution
            for term in ("Signed-off-by", "git commit -s", "MIT License", "CLA")
        )

        # Assert
        self.assertTrue(holder_is_declared)
        self.assertTrue(dco_is_documented)

    def test_security_policy_has_required_sections_and_release_rejects_placeholder(self) -> None:
        # Arrange
        security_path = ROOT / "SECURITY.md"
        security = security_path.read_text(encoding="utf-8")
        checker = ReleasePlaceholderChecker(security_path)

        # Act
        required_content = all(
            phrase in security
            for phrase in (
                "Supported versions",
                "private vulnerability",
                "best-effort",
                "No response time is guaranteed",
                "Scope",
                "disclosure",
                "7 calendar days",
            )
        )
        contact_is_named = "SECURITY_CONTACT" in security or re.search(
            r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", security
        ) is not None
        normal_errors = checker.errors(for_release=False)
        release_errors = checker.errors(for_release=True)

        # Assert
        self.assertTrue(required_content)
        self.assertTrue(contact_is_named)
        self.assertEqual(normal_errors, [])
        if "SECURITY_CONTACT" in security:
            self.assertTrue(any("SECURITY_CONTACT" in error for error in release_errors))
        else:
            self.assertEqual(release_errors, [])

    def test_release_checker_rejects_the_security_contact_placeholder(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            security_path = Path(directory) / "SECURITY.md"
            security_path.write_text("Contact SECURITY_CONTACT.\n", encoding="utf-8")

            # Act
            errors = ReleasePlaceholderChecker(security_path).errors(for_release=True)

            # Assert
            self.assertTrue(any("SECURITY_CONTACT" in error for error in errors))

    def test_replacing_the_security_contact_unblocks_release_validation(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            security_path = Path(directory) / "SECURITY.md"
            security_path.write_text("Contact security@example.com.\n", encoding="utf-8")

            # Act
            errors = ReleasePlaceholderChecker(security_path).errors(for_release=True)

            # Assert
            self.assertEqual(errors, [])

    def test_security_patch_windows_match_the_security_patching_policy(self) -> None:
        # Arrange
        security = (ROOT / "SECURITY.md").read_text(encoding="utf-8")
        patching = (ROOT / "docs/security/patching.md").read_text(encoding="utf-8")

        # Act
        security_windows = self._patch_windows(security)
        patching_windows = self._patch_windows(patching)
        security_exception = self._critical_high_exception(security)
        patching_exception = self._critical_high_exception(patching)

        # Assert
        self.assertEqual(security_windows, patching_windows)
        self.assertEqual(
            security_exception,
            "For `wasmtime` and the cryptographic or TLS libraries `rustls`, `ring`, and `aws-lc-rs`, critical and high findings have a 72-hour patch window.",
        )
        self.assertEqual(security_exception, patching_exception)

    def test_release_workflow_blocks_an_unconfigured_security_contact(self) -> None:
        # Arrange
        workflow = yaml.load(
            (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )
        steps = workflow["jobs"]["validate"]["steps"]

        # Act
        contact_checks = [
            index
            for index, step in enumerate(steps)
            if "check_release_placeholders.py --for-release" in step.get("run", "")
        ]
        build_steps = [
            index
            for index, step in enumerate(steps)
            if "Check and test publishable Rust SDKs" in step.get("name", "")
        ]

        # Assert
        self.assertEqual(len(contact_checks), 1)
        self.assertEqual(len(build_steps), 1)
        self.assertLess(contact_checks[0], build_steps[0])

    def test_dco_workflow_checks_pull_request_head_with_full_history(self) -> None:
        # Arrange
        workflow = yaml.load(
            (ROOT / ".github/workflows/dco.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )
        steps = workflow["jobs"]["dco"]["steps"]
        checkout = steps[0]
        run = next(step for step in steps if "run" in step)["run"]

        # Act
        pull_request_trigger = "pull_request" in workflow["on"]
        checks_head = "github.event.pull_request.head.sha" in checkout["with"]["ref"]
        fetches_full_history = checkout["with"]["fetch-depth"] == "0"
        invokes_checker = "scripts/internal/check_dco.py" in run

        # Assert
        self.assertTrue(pull_request_trigger)
        self.assertTrue(checks_head)
        self.assertTrue(fetches_full_history)
        self.assertTrue(invokes_checker)

    @staticmethod
    def _patch_windows(source: str) -> dict[str, tuple[str, str]]:
        lines = source.splitlines()
        header = "| Severity | Triage | Patch merged |"
        start = lines.index(header)
        windows = {}
        for line in lines[start + 1 :]:
            if not line.startswith("|"):
                break
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            if not cells or all(re.fullmatch(r"[-: ]+", cell) for cell in cells):
                continue
            windows[cells[0]] = (cells[1], cells[2])
        return windows

    @staticmethod
    def _critical_high_exception(source: str) -> str:
        normalized = re.sub(r"\s+", " ", source)
        match = re.search(r"For `wasmtime`.*?patch window\.", normalized)
        if match is None:
            raise AssertionError("security patch policy must define the 72-hour exception")
        return match.group(0)


if __name__ == "__main__":
    unittest.main()
