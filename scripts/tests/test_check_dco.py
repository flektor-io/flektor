from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_dco import Commit, DcoChecker


class DcoCheckerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        subprocess.run(["git", "init", "-q", "--initial-branch=main"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Alice Contributor"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "alice@example.com"], cwd=self.root, check=True)
        (self.root / "history.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "add", "history.txt"], cwd=self.root, check=True)
        self._git("commit", "-m", "base")
        self.base = self._git("rev-parse", "HEAD")
        self.checker = DcoChecker(self.root)

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _git(self, *arguments: str, env: dict[str, str] | None = None) -> str:
        result = subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
            env=env,
        )
        return result.stdout.strip()

    def _commit(self, message: str, author: tuple[str, str] | None = None) -> str:
        (self.root / "history.txt").write_text(message + "\n", encoding="utf-8")
        self._git("add", "history.txt")
        env = os.environ.copy()
        if author:
            env.update({"GIT_AUTHOR_NAME": author[0], "GIT_AUTHOR_EMAIL": author[1]})
        self._git("commit", "-m", message, env=env)
        return self._git("rev-parse", "HEAD")

    def test_matching_author_signoff_is_accepted(self) -> None:
        # Arrange
        head = self._commit("change\n\nSigned-off-by: Alice Contributor <alice@example.com>")
        commit = self.checker.commits(self.base, head)[0]

        # Act
        valid = self.checker.has_valid_signoff(commit)

        # Assert
        self.assertTrue(valid)

    def test_matching_committer_signoff_is_accepted_when_author_differs(self) -> None:
        # Arrange
        head = self._commit(
            "change\n\nSigned-off-by: Alice Contributor <alice@example.com>",
            author=("External Author", "external@example.com"),
        )
        commit = self.checker.commits(self.base, head)[0]

        # Act
        valid = self.checker.has_valid_signoff(commit)

        # Assert
        self.assertTrue(valid)

    def test_unsigned_and_foreign_signed_commits_are_rejected(self) -> None:
        # Arrange
        unsigned = Commit(
            "a" * 40, "Alice Contributor", "alice@example.com", "Alice Contributor",
            "alice@example.com", (), "unsigned change",
        )
        foreign = Commit(
            "b" * 40, "Alice Contributor", "alice@example.com", "Alice Contributor",
            "alice@example.com", (),
            "change\n\nSigned-off-by: Other Person <other@example.com>",
        )

        # Act
        valid = [self.checker.has_valid_signoff(commit) for commit in (unsigned, foreign)]

        # Assert
        self.assertEqual(valid, [False, False])

    def test_signoff_in_commit_body_is_not_treated_as_a_trailer(self) -> None:
        # Arrange
        commit = Commit(
            "d" * 40,
            "Alice Contributor",
            "alice@example.com",
            "Alice Contributor",
            "alice@example.com",
            (),
            "change\n\nSigned-off-by: Alice Contributor <alice@example.com>\n\nMore prose",
        )

        # Act
        valid = self.checker.has_valid_signoff(commit)

        # Assert
        self.assertFalse(valid)

    def test_platform_pull_request_merge_commit_is_ignored(self) -> None:
        # Arrange
        merge = Commit(
            "c" * 40,
            "GitHub",
            "noreply@github.com",
            "GitHub",
            "noreply@github.com",
            ("a" * 40, "b" * 40),
            "Merge pull request #42 from flektor-io/feature",
        )

        # Act
        valid = self.checker.has_valid_signoff(merge)

        # Assert
        self.assertTrue(valid)

    def test_report_identifies_unsigned_commit_and_repair_command(self) -> None:
        # Arrange
        head = self._commit("unsigned change")

        # Act
        self.checker.check(self.base, head)
        report = self.checker.report()

        # Assert
        self.assertIn("Signed-off-by", report)
        self.assertIn("git commit --amend -s", report)
        self.assertIn("unsigned change", report)


if __name__ == "__main__":
    unittest.main()
