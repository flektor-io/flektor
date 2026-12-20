from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

import sys
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_commit_messages import CommitLinter


class CommitLinterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        subprocess.run(["git", "init", "-q", "--initial-branch=main"], cwd=self.root, check=True)
        self._git("config", "user.name", "Commit Author")
        self._git("config", "user.email", "commit@example.com")
        self._commit("Initial commit")
        self.base = self._git("rev-parse", "HEAD")
        self.linter = CommitLinter(self.root)

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _git(self, *arguments: str) -> str:
        result = subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def _commit(self, message: str, filename: str | None = None) -> str:
        path = self.root / (filename or f"change-{len(list(self.root.glob('change-*')))}.txt")
        path.write_text(message + "\n", encoding="utf-8")
        self._git("add", path.name)
        self._git("commit", "-m", message)
        return self._git("rev-parse", "HEAD")

    def test_linter_rejects_bad_type_long_subject_and_period(self) -> None:
        # Arrange
        self._commit("unknown(core): preserve committed receipts")
        self._commit("fix(core): preserve committed receipts.")
        self._commit("feat(core): added workflow hooks")
        self._commit("feat(runtime): preserve " + "a" * 70)

        # Act
        violations = self.linter.violations(self.base, "HEAD")
        reasons = {violation.reason for violation in violations}

        # Assert
        self.assertIn("unsupported type 'unknown'", reasons)
        self.assertIn("imperative summary must not end with a period", reasons)
        self.assertIn("summary must use the imperative mood", reasons)
        self.assertIn("subject exceeds 72 characters", reasons)
        self.assertNotIn("breaking changes require one Migration footer", reasons)

    def test_linter_accepts_a_breaking_change_without_a_legacy_migration_footer(self) -> None:
        # Arrange
        head = self._commit(
            "feat(sdk)!: remove legacy session\n\nBREAKING CHANGE: use Flektor."
        )

        # Act
        violations = self.linter.violations(self.base, head)

        # Assert
        self.assertEqual(violations, [])

    def test_baseline_exempts_only_commits_present_when_it_was_generated(self) -> None:
        # Arrange
        old_head = self._commit("legacy subject")
        recorded = self.linter.write_baseline()
        new_head = self._commit("new invalid subject")
        violations = self.linter.violations(self.base, new_head)

        # Act
        baseline_errors = self.linter.baseline_errors()

        # Assert
        self.assertEqual(recorded, len(self.linter.history.revisions(old_head)))
        self.assertEqual(baseline_errors, [])
        self.assertEqual([item.commit.subject for item in violations], ["new invalid subject"])

    def test_baseline_rejects_invalid_and_duplicate_hashes(self) -> None:
        # Arrange
        self.linter.write_baseline()
        baseline_path = self.root / "scripts/internal/commit-lint-baseline.txt"
        baseline_path.write_text("not-a-hash\nnot-a-hash\n", encoding="utf-8")

        # Act
        errors = self.linter.baseline_errors()

        # Assert
        self.assertIn("commit lint baseline contains an invalid commit hash", errors)
        self.assertIn("commit lint baseline contains duplicate commit hashes", errors)

    def test_baseline_captures_commits_from_every_local_ref(self) -> None:
        # Arrange
        self._git("checkout", "-q", "-b", "backup")
        backup_commit = self._commit("legacy backup change", "backup.txt")
        self._git("checkout", "-q", "main")
        main_commit = self._commit("legacy main change", "main.txt")

        # Act
        recorded = self.linter.write_baseline()
        hashes = set(
            (self.root / "scripts/internal/commit-lint-baseline.txt")
            .read_text(encoding="utf-8")
            .splitlines()
        )

        # Assert
        self.assertIn(backup_commit, hashes)
        self.assertIn(main_commit, hashes)
        self.assertEqual(recorded, len(self.linter.history.revisions()))

    def test_commit_lint_workflow_checks_pull_request_commits_without_required_status(self) -> None:
        # Arrange
        repository_root = Path(__file__).resolve().parents[2]
        workflow = yaml.load(
            (repository_root / ".github/workflows/commit-lint.yml").read_text(encoding="utf-8"),
            Loader=yaml.BaseLoader,
        )
        job = workflow["jobs"]["commit-lint"]
        steps = job["steps"]

        # Act
        checkout = next(
            step for step in steps if step.get("uses", "").startswith("actions/checkout")
        )
        lint_step = next(
            step for step in steps if "check_commit_messages.py" in step.get("run", "")
        )
        required_configuration = "required:" in str(workflow)

        # Assert
        self.assertIn("pull_request", workflow["on"])
        self.assertEqual(checkout["with"]["fetch-depth"], "0")
        self.assertIn("BASE_SHA", lint_step["env"])
        self.assertIn("HEAD_SHA", lint_step["env"])
        self.assertFalse(required_configuration)

    def test_platform_pull_request_merge_commits_are_ignored(self) -> None:
        # Arrange
        self._git("checkout", "-q", "-b", "feature")
        self._commit("feat(core): preserve receipt order", "feature.txt")
        self._git("checkout", "-q", "main")
        self._commit("fix(core): retain signal order", "main.txt")
        merge_subject = "Merge pull request #42 from flektor-io/feature"
        self._git("merge", "--no-ff", "-m", merge_subject, "feature")

        # Act
        violations = self.linter.violations(self.base, "HEAD")

        # Assert
        self.assertEqual(violations, [])


if __name__ == "__main__":
    unittest.main()
