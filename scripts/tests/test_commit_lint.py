from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import sys
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_commit_messages import CommitLinter
from check_dco import DcoChecker
from commit_history import CommitHistory, CommitParser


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

    def test_linter_accepts_imperative_verbs_that_end_in_ing(self) -> None:
        # Arrange
        self._commit("chore: bring the branch up to date with main")

        # Act
        violations = self.linter.violations(self.base, "HEAD")

        # Assert
        self.assertEqual(violations, [])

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


AUTHOR = ("Zoë Author", "zoe@example.com")
COMMITTER = ("Commit Author", "commit@example.com")
SIGNOFF = "Signed-off-by: Commit Author <commit@example.com>"
MERGE_SUBJECT = "Merge pull request #7 from flektor-io/side"


class CommitReaderTests(unittest.TestCase):
    """Both readers over one history: shared record mechanics, separate policies."""

    def setUp(self) -> None:
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        self.root = Path(temporary_directory.name)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        self.clock = 1_700_000_000
        self._git("init", "-q", "--initial-branch=main")
        self.base = self._commit("chore: base")
        self.signed = self._commit(
            "fix(core): preserve señal order\n\nCorrige la señal ✓.\n\n"
            "Reviewed-by: Zoë Author <zoe@example.com>\n" + SIGNOFF
        )
        self.bad_subject = self._commit("feat(core): Added hooks.\n\n" + SIGNOFF)
        self.body_signoff = self._commit("docs: explain sign-off\n\n" + SIGNOFF + "\n\nMore prose.")
        self._git("checkout", "-q", "-b", "side")
        self.foreign = self._commit(
            "test: cover readers\n\nSigned-off-by: Other Person <other@example.com>"
        )
        self._git("checkout", "-q", "main")
        self._git("merge", "-q", "--no-ff", "-m", MERGE_SUBJECT, "side", env=self._identity())
        self.merge = self._git("rev-parse", "HEAD")

    def _identity(self) -> dict[str, str]:
        self.clock += 60
        return dict(
            self.env,
            GIT_AUTHOR_NAME=AUTHOR[0],
            GIT_AUTHOR_EMAIL=AUTHOR[1],
            GIT_AUTHOR_DATE=f"{self.clock} +0000",
            GIT_COMMITTER_NAME=COMMITTER[0],
            GIT_COMMITTER_EMAIL=COMMITTER[1],
            GIT_COMMITTER_DATE=f"{self.clock} +0000",
        )

    def _git(self, *arguments: str, env: dict[str, str] | None = None) -> str:
        return subprocess.run(
            ["git", *arguments], cwd=self.root, check=True, capture_output=True,
            text=True, env=env or self.env,
        ).stdout.strip()

    def _commit(self, message: str) -> str:
        self._git("commit", "-q", "--allow-empty", "-m", message, env=self._identity())
        return self._git("rev-parse", "HEAD")

    def _synthetic(self, stdout: str):
        return patch.object(
            subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout, "")
        )

    def _read(self, dco_records: str, history_records: str):
        with self._synthetic(dco_records):
            dco = DcoChecker(self.root).commits("base", "head")
        with self._synthetic(history_records):
            history = CommitHistory(self.root).commits("base..head")
        return dco, history

    def _run_checker(self, script: str) -> tuple[int, str, str]:
        path = Path(__file__).resolve().parents[1] / "internal" / script
        result = subprocess.run(
            [sys.executable, str(path), "--root", str(self.root), "--base", self.base, "--head", "HEAD"],
            capture_output=True, text=True, encoding="utf-8",
            env=dict(self.env, PYTHONIOENCODING="utf-8"),
        )
        return result.returncode, result.stdout, result.stderr

    def test_readers_agree_on_fields_and_keep_their_own_order(self) -> None:
        # Arrange
        ordered = [self.signed, self.bad_subject, self.body_signoff, self.foreign, self.merge]

        # Act
        dco = DcoChecker(self.root).commits(self.base, "HEAD")
        history = CommitHistory(self.root).commits(f"{self.base}..HEAD")

        # Assert
        self.assertEqual([commit.sha for commit in history], ordered)
        self.assertEqual([commit.sha for commit in dco], ordered[::-1])
        self.assertEqual(
            [(c.parents, c.message, c.subject) for c in dco[::-1]],
            [(c.parents, c.message, c.subject) for c in history],
        )
        self.assertEqual(
            [c.parents for c in history],
            [(self.base,), (self.signed,), (self.bad_subject,), (self.body_signoff,),
             (self.body_signoff, self.foreign)],
        )
        self.assertEqual([c.timestamp for c in history], [1_700_000_000 + 60 * n for n in range(2, 7)])
        self.assertEqual(
            {(c.author_name, c.author_email, c.committer_name, c.committer_email) for c in dco},
            {AUTHOR + COMMITTER},
        )
        self.assertEqual(
            history[0].message,
            "fix(core): preserve señal order\n\nCorrige la señal ✓.\n\n"
            "Reviewed-by: Zoë Author <zoe@example.com>\n" + SIGNOFF,
        )

    def test_dco_and_lint_report_independent_violations_in_order(self) -> None:
        # Arrange
        bad = f"- {self.bad_subject[:12]} feat(core): Added hooks.: "

        # Act
        dco = self._run_checker("check_dco.py")
        lint = self._run_checker("check_commit_messages.py")

        # Assert
        self.assertEqual(
            dco,
            (1, "",
             "Each commit must include Signed-off-by matching its author or committer. "
             "Add it with `git commit --amend -s` or rebase the affected commits.\n"
             f"- {self.foreign[:12]} test: cover readers\n"
             f"- {self.body_signoff[:12]} docs: explain sign-off\n"),
        )
        self.assertEqual(
            lint,
            (1, "",
             "Commit messages must use an allowed type, a lowercase imperative summary of at most "
             "72 characters. Mark incompatible changes with ! or a BREAKING CHANGE footer.\n"
             f"{bad}imperative summary must not end with a period\n"
             f"{bad}imperative summary must start with a lowercase verb\n"
             f"{bad}summary must use the imperative mood\n"),
        )

    def test_readers_agree_on_synthetic_boundaries(self) -> None:
        for newline in ("\n", "\r\n"):
            message = newline.join(("fix: a", "", SIGNOFF))
            cases = {
                "record": (message + newline, "p1 p2", [(("p1", "p2"), message)]),
                "blank body": ("", "p1", [(("p1",), "")]),
                "only newlines": (newline * 3, "p1", [(("p1",), "")]),
                "absent parents": ("fix: a", "", [((), "fix: a")]),
            }
            for name, (body, parents, expected) in cases.items():
                with self.subTest(case=name, newline=newline):
                    # Arrange
                    end = "\x1e" + newline

                    # Act
                    dco, history = self._read(
                        f"s1\0A\0a@x\0C\0c@x\0{parents}\0{body}{end}" * 2,
                        f"s1\x001\0{parents}\0{body}{end}" * 2,
                    )

                    # Assert
                    self.assertEqual([(c.parents, c.message) for c in dco], expected * 2)
                    self.assertEqual([(c.parents, c.message) for c in history], expected * 2)

    def test_readers_skip_truncated_and_empty_records(self) -> None:
        cases = {
            "empty output": ("", ""),
            "separators only": ("\x1e\n\x1e\n", "\x1e\n\x1e\n"),
            "missing message field": ("s1\0A\0a@x\0C\0c@x\0p1", "s1\x001\0p1"),
            "empty sha": ("\0A\0a@x\0C\0c@x\0p1\0m\x1e", "\x001\0p1\0m\x1e"),
        }
        for name, (dco_records, history_records) in cases.items():
            with self.subTest(case=name):
                # Act
                dco, history = self._read(dco_records, history_records)

                # Assert
                self.assertEqual((dco, history), ([], []))

    def test_readers_truncate_a_message_at_the_record_separator(self) -> None:
        # Arrange
        head = self._commit("fix: a\n\nbefore\x1eafter\n\n" + SIGNOFF)

        # Act
        dco = DcoChecker(self.root).commits(self.merge, head)
        history = CommitHistory(self.root).commits(f"{self.merge}..{head}")

        # Assert
        self.assertEqual([c.message for c in dco], ["fix: a\n\nbefore"])
        self.assertEqual([c.message for c in history], ["fix: a\n\nbefore"])

    def test_known_record_differences_stay_with_each_reader(self) -> None:
        # Act
        dco, history = self._read(
            "s1\0A\0a@x\0C\0c@x\0\0\n\nfix: a\x1e", "s1\x001\0\0\n\nfix: a\x1e"
        )
        blank_dco, blank_history = self._read(
            " \0A\0a@x\0C\0c@x\0\0m\x1e", " \x001\0\0m\x1e"
        )

        # Assert
        self.assertEqual((dco[0].subject, history[0].subject), ("fix: a", ""))
        self.assertEqual((blank_dco, [c.sha for c in blank_history]), ([], [" "]))

    def test_known_trailer_block_differences_are_not_consolidated(self) -> None:
        cases = {
            "footer with a space after the sign-off": f"fix: a\n\n{SIGNOFF}\nBREAKING CHANGE: b",
            "indented final trailer": f"fix: a\n\n  {SIGNOFF}",
        }
        for name, message in cases.items():
            with self.subTest(case=name):
                # Act
                dco_block = DcoChecker._trailer_lines(message)
                history_block = CommitParser.trailer_lines(message)

                # Assert
                self.assertEqual(dco_block, [])
                self.assertIn(SIGNOFF, history_block)


if __name__ == "__main__":
    unittest.main()
