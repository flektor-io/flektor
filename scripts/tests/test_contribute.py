"""Exercise contribution commands against an isolated local origin."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import contribute


SUBJECT = "fix(testing): require the requested service"


class ContributionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "checkout"
        self.origin = Path(temp.name) / "origin.git"
        self.root.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_ALLOW_PROTOCOL="file", PYTHON=sys.executable)
        self.bash = os.environ.get("BASH_FOR_TESTS", "bash")
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Fixture Author")
        self.git("config", "user.email", "fixture@example.org")
        self.git("init", "-q", "--bare", "-b", "main", str(self.origin))
        self.git("remote", "add", "origin", str(self.origin))
        scripts = self.root / "scripts"
        (scripts / "internal").mkdir(parents=True)
        shutil.copyfile(ROOT / "scripts/contribute.sh", scripts / "contribute.sh")
        for module in ("contribute", "check_dco", "check_commit_messages", "commit_history",
                       "contribution_policy"):
            file = Path("scripts/internal") / f"{module}.py"
            shutil.copyfile(ROOT / file, self.root / file)
        (scripts / "check.sh").write_text(
            'echo "validated $*"\n'
            'if [ -e fail ]; then exit 7; fi\n'
            'if [ -e mutate ]; then echo changed >> mutate; fi\n', encoding="utf-8", newline="\n")
        self.git("add", "scripts")
        self.git("commit", "-qm", "initial")
        self.git("push", "-q", "origin", "main")
        self.base = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True, env=self.env).strip()

    def invoke(self, *args, success=True):
        result = subprocess.run([self.bash, "./scripts/contribute.sh", *args], cwd=self.root,
                                text=True, capture_output=True, env=self.env)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result.stdout + result.stderr

    def write(self, name):
        (self.root / name).write_bytes(b"fixture\n")

    def test_fresh_base_explicit_paths_and_followup(self):
        self.git("commit", "--allow-empty", "-qm", "unrelated local commit")
        self.invoke("start", "fix/imp-02")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("branch", "--show-current"), "fix/imp-02")
        self.assertEqual(self.git("for-each-ref", "--format=%(upstream)", "refs/heads/fix"), "")
        self.write("two words")
        output = self.invoke("submit", SUBJECT, "affected", "flektor-host", "--", "two words")
        self.assertIn("validated affected flektor-host", output)
        self.assertIn("Signed-off-by: Fixture Author <fixture@example.org>", self.git("log", "-1", "--format=%B"))
        (self.root / "two words").unlink()
        self.invoke("submit", "test(host): remove fixture", "--", "two words")
        self.assertEqual(self.git("rev-list", "--count", "origin/main..HEAD"), "2")
        self.assertEqual(self.git("rev-parse", "origin/fix/imp-02"), self.git("rev-parse", "HEAD"))
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/main").split()[0], self.base)

    def test_rejects_unmanaged_branches_and_dirty_start(self):
        self.invoke("submit", SUBJECT, "--", "anything", success=False)
        self.git("switch", "-q", "-c", "test/unmanaged")
        self.invoke("push", success=False)
        self.write("work")
        self.invoke("start", "fix/imp-03", success=False)
        self.invoke("start", "../main", success=False)
        self.assertEqual(self.git("branch", "--show-current"), "test/unmanaged")
        self.assertEqual(self.git("status", "--short"), "?? work")

    def test_preserves_unlisted_and_staged_changes(self):
        self.invoke("start", "test/example")
        self.write("one")
        self.write("other")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        self.assertFalse(self.git("diff", "--cached", "--name-only"))
        self.git("add", "other")
        self.invoke("submit", SUBJECT, "--", "one", "other", success=False)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "other")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_invalid_message_failed_check_and_mutation_never_commit(self):
        self.invoke("start", "test/example")
        self.write("fail")
        self.assertIn("imperative", self.invoke("submit", "bad", "--", "fail", success=False))
        self.assertIn("validated docs", self.invoke("submit", SUBJECT, "docs", "--", "fail", success=False))
        (self.root / "fail").rename(self.root / "mutate")
        self.assertIn("during validation", self.invoke("submit", SUBJECT, "--", "mutate", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertFalse(self.git("diff", "--cached", "--name-only"))

    def test_retry_after_remote_rejection_does_not_duplicate_commit(self):
        self.invoke("start", "test/example")
        self.write("one")
        self.git("-C", str(self.origin), "config", "receive.denyCurrentBranch", "refuse")
        self.git("-C", str(self.origin), "config", "core.bare", "false")
        self.git("-C", str(self.origin), "symbolic-ref", "HEAD", "refs/heads/test/example")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        tip = self.git("rev-parse", "HEAD")
        self.assertNotEqual(tip, self.base)
        self.git("-C", str(self.origin), "config", "core.bare", "true")
        self.invoke("push")
        self.assertEqual(self.git("rev-parse", "origin/test/example"), tip)
        self.git("commit", "--allow-empty", "-qm", "test(host): add unchecked commit")
        self.invoke("push", success=False)
        self.assertEqual(self.git("rev-parse", "origin/test/example"), tip)

    def test_unsigned_earlier_commit_blocks_submission(self):
        self.invoke("start", "test/example")
        self.git("commit", "--allow-empty", "-qm", "test(host): add fixture")
        self.write("new")
        self.assertIn("Signed-off-by", self.invoke("submit", SUBJECT, "--", "new", success=False))
        self.assertFalse(self.git("ls-remote", "origin", "refs/heads/test/example"))

    def test_parallel_publisher_cannot_be_overwritten(self):
        self.invoke("start", "test/parallel")
        self.git("switch", "-qc", "other")
        self.git("commit", "--allow-empty", "-qm", "test(host): simulate another checkout")
        other = self.git("rev-parse", "HEAD")
        self.git("push", "-q", "origin", "HEAD:refs/heads/test/parallel")
        self.git("switch", "-q", "test/parallel")
        self.write("one")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        self.assertNotEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("-C", str(self.origin), "rev-parse", "test/parallel"), other)

    def test_identity_override_prevents_signoff(self):
        self.invoke("start", "test/identity")
        self.write("new")
        self.env["GIT_COMMITTER_NAME"] = "Override"
        self.assertIn("identity overrides", self.invoke("submit", SUBJECT, "--", "new", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)


    def test_bare_task_id_suggests_a_typed_name_and_branded_names_are_rejected(self):
        self.assertIn("start fix/imp-02", self.invoke("start", "IMP-02", success=False))
        for branch in ("codex/imp-02", "claude/imp-02", "fix/claude-imp-02", "docs/made-with-help"):
            with self.subTest(branch=branch):
                self.invoke("start", branch, success=False)
        self.assertEqual(self.git("branch", "--show-current"), "main")
        self.invoke("start", "fix/anthropic-connector-timeout")

    def test_unpublished_legacy_branch_resumes_under_a_typed_name(self):
        self.git("switch", "-q", "-c", "codex/old")
        self.git("config", "branch.codex/old.flektorBase", self.base)
        self.write("one")
        self.assertIn("git branch -m", self.invoke("submit", SUBJECT, "--", "one", success=False))
        self.git("branch", "-m", "codex/old", "fix/old")
        self.invoke("submit", SUBJECT, "--", "one")
        self.assertEqual(self.git("rev-parse", "origin/fix/old^"), self.base)

    def test_assistant_identity_never_commits(self):
        self.invoke("start", "fix/identity")
        self.write("new")
        for key, value in (("user.name", "Claude Opus 4.6"), ("user.email", "noreply@anthropic.com")):
            with self.subTest(key=key):
                previous = self.git("config", key)
                self.git("config", key, value)
                output = self.invoke("submit", SUBJECT, "--", "new", success=False)
                self.assertIn("assistant", output)
                self.assertNotIn(value, output)
                self.git("config", key, previous)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_assistant_authors_and_coauthors_already_committed_block_publication(self):
        self.invoke("start", "fix/history")
        trailer = "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
        signoff = "Signed-off-by: Fixture Author <fixture@example.org>"
        for extra in (["-m", f"{trailer}\n{signoff}"],
                      ["-m", signoff, "--author", "Codex <codex@openai.com>"]):
            with self.subTest(extra=extra[-1]):
                self.git("commit", "--allow-empty", "-qm", "test(host): add fixture", *extra)
                self.write("new")
                self.assertIn("assistant", self.invoke("submit", SUBJECT, "--", "new", success=False))
                self.git("reset", "-q", "--hard", self.base)
        self.assertFalse(self.git("ls-remote", "origin", "refs/heads/fix/history"))

    def test_hook_injected_credit_is_undone_before_publication(self):
        self.invoke("start", "fix/hook")
        hook = self.root / ".git/hooks/commit-msg"
        hook.write_bytes(b'#!/bin/sh\n'
                         b'printf "Co-Authored-By: Claude <noreply@anthropic.com>\\n" >> "$1"\n')
        hook.chmod(0o755)
        self.write("one")
        self.assertIn("was undone", self.invoke("submit", SUBJECT, "--", "one", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("status", "--short"), "?? one")
        self.assertFalse(self.git("ls-remote", "origin", "refs/heads/fix/hook"))
        hook.unlink()
        self.invoke("submit", SUBJECT, "--", "one")

    def test_human_coauthor_and_assisted_work_publish_the_same_metadata(self):
        self.invoke("start", "fix/human")
        coauthor = "Co-authored-by: Claude Shannon <shannon@example.org>"
        signoff = "Signed-off-by: Fixture Author <fixture@example.org>"
        self.git("commit", "--allow-empty", "-qm", "test(host): add fixture",
                 "-m", "Fix the Claude API timeout reported by Codex users.",
                 "-m", f"{coauthor}\n{signoff}")
        tip = self.git("rev-parse", "HEAD")
        self.git("config", "branch.fix/human.flektorValidated", tip)
        self.invoke("push")
        self.assertEqual(self.git("rev-parse", "origin/fix/human"), tip)

    def test_check_and_submit_select_automatically_and_keep_explicit_suites(self):
        self.invoke("start", "fix/auto")
        self.assertIn("validated auto", self.invoke("check"))
        self.write("one")
        self.assertIn("validated auto", self.invoke("submit", SUBJECT, "--", "one"))
        self.write("two")
        self.assertIn("validated docs", self.invoke("submit", SUBJECT, "docs", "--", "two"))

    def test_pr_without_a_body_prepares_an_editable_draft_and_publishes_nothing(self):
        template = self.root / ".github/PULL_REQUEST_TEMPLATE.md"
        template.parent.mkdir()
        shutil.copyfile(ROOT / ".github/PULL_REQUEST_TEMPLATE.md", template)
        self.git("add", ".github")
        self.git("commit", "-qm", "docs: add template")
        self.git("push", "-q", "origin", "main")
        self.invoke("start", "fix/draft")
        self.write("one")
        self.invoke("submit", SUBJECT, "--", "one")
        output = self.invoke("pr")
        draft = self.root / ".git/flektor-pr-draft.md"
        self.assertIn("Draft written", output)
        body = draft.read_text(encoding="utf-8")
        for expected in (SUBJECT, "- `one`", "No receipt", "CI for this SHA: pending",
                         "Signed-off-by"):
            self.assertIn(expected, body)
        self.assertFalse(self.git("status", "--porcelain"))
        draft.write_text("edited\n", encoding="utf-8")
        self.assertIn("A draft exists", self.invoke("pr", success=False))
        self.assertEqual(draft.read_text(encoding="utf-8"), "edited\n")

    def test_pull_request_checks_fields_and_account_with_a_stub_cli(self):
        self.invoke("start", "fix/pr")
        self.write("one")
        self.invoke("submit", SUBJECT, "--", "one")
        stub = self.root.parent / "bin"
        stub.mkdir()
        log = stub / "created"
        (stub / "gh").write_bytes((
            '#!/bin/sh\n'
            'if [ "$1" = api ]; then printf \'{"login":"%s","type":"%s"}\' "$GH_LOGIN" "$GH_TYPE"\n'
            f'else echo "$@" >> "{log.as_posix()}"; fi\n').encode())
        (stub / "gh").chmod(0o755)
        self.env.update(PATH=f"{stub}{os.pathsep}{self.env['PATH']}", GH_LOGIN="person",
                        GH_TYPE="User")
        body = self.root.parent / "body.md"

        def rejected(text, expected):
            body.write_text(text, encoding="utf-8")
            self.assertIn(expected, self.invoke("pr", str(body), success=False))
            self.assertFalse(log.exists())

        rejected("Fix it.\n\n_Generated by [Claude Code](https://claude.ai/code)_\n", "footer")
        rejected("Fix it.\nhttps://claude.ai/code/session_01abc\n", "session")
        self.env.update(GH_LOGIN="claude[bot]", GH_TYPE="Bot")
        rejected("Fix it.\n", "not a person's account")
        self.env.update(GH_LOGIN="someone-else", GH_TYPE="User")
        self.git("config", "flektor.githubAccount", "person")
        rejected("Fix it.\n", "flektor.githubAccount")
        self.env["GH_LOGIN"] = "person"
        body.write_text("> Generated by Claude, says the quoted diagnostic.\n", encoding="utf-8")
        self.invoke("pr", str(body))
        self.assertIn("pr create --base main --head fix/pr", log.read_text(encoding="utf-8"))


class PullRequestTests(unittest.TestCase):
    def test_pr_and_monitor_never_merge(self):
        template = ROOT / ".github/PULL_REQUEST_TEMPLATE.md"
        with (
            patch.object(contribute.os, "chdir"),
            patch.object(contribute, "current", return_value=("fix/task", "base", "tip")),
            patch.object(contribute, "checked_tip"),
            patch.object(contribute, "remote_tip", return_value="tip"),
            patch.object(contribute, "verify_history"),
            patch.object(contribute, "verify_account"),
            patch.object(contribute, "git", return_value=SUBJECT),
            patch.object(contribute, "run") as command,
        ):
            with patch.object(sys, "argv", ["contribute", "pr", str(template)]):
                contribute.main()
            command.assert_called_once_with("gh", "pr", "create", "--base", "main", "--head",
                                            "fix/task", "--title", SUBJECT, "--body-file", str(template))
            command.reset_mock()
            with patch.object(sys, "argv", ["contribute", "monitor"]):
                contribute.main()
            command.assert_called_once_with("gh", "pr", "checks", "fix/task", "--watch", "--fail-fast")
