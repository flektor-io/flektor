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
        for module in ("contribute", "check_dco", "check_commit_messages", "commit_history"):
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
        self.invoke("start", "IMP-02")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("branch", "--show-current"), "codex/imp-02")
        self.assertEqual(self.git("for-each-ref", "--format=%(upstream)", "refs/heads/codex"), "")
        self.write("two words")
        output = self.invoke("submit", SUBJECT, "affected", "flektor-host", "--", "two words")
        self.assertIn("validated affected flektor-host", output)
        self.assertIn("Signed-off-by: Fixture Author <fixture@example.org>", self.git("log", "-1", "--format=%B"))
        (self.root / "two words").unlink()
        self.invoke("submit", "test(host): remove fixture", "--", "two words")
        self.assertEqual(self.git("rev-list", "--count", "origin/main..HEAD"), "2")
        self.assertEqual(self.git("rev-parse", "origin/codex/imp-02"), self.git("rev-parse", "HEAD"))
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/main").split()[0], self.base)

    def test_rejects_unmanaged_branches_and_dirty_start(self):
        self.invoke("submit", SUBJECT, "--", "anything", success=False)
        self.git("switch", "-q", "-c", "codex/unmanaged")
        self.invoke("push", success=False)
        self.write("work")
        self.invoke("start", "IMP-03", success=False)
        self.invoke("start", "../main", success=False)
        self.assertEqual(self.git("branch", "--show-current"), "codex/unmanaged")
        self.assertEqual(self.git("status", "--short"), "?? work")

    def test_preserves_unlisted_and_staged_changes(self):
        self.invoke("start", "example")
        self.write("one")
        self.write("other")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        self.assertFalse(self.git("diff", "--cached", "--name-only"))
        self.git("add", "other")
        self.invoke("submit", SUBJECT, "--", "one", "other", success=False)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "other")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_invalid_message_failed_check_and_mutation_never_commit(self):
        self.invoke("start", "example")
        self.write("fail")
        self.assertIn("imperative", self.invoke("submit", "bad", "--", "fail", success=False))
        self.assertIn("validated docs", self.invoke("submit", SUBJECT, "docs", "--", "fail", success=False))
        (self.root / "fail").rename(self.root / "mutate")
        self.assertIn("during validation", self.invoke("submit", SUBJECT, "--", "mutate", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertFalse(self.git("diff", "--cached", "--name-only"))

    def test_retry_after_remote_rejection_does_not_duplicate_commit(self):
        self.invoke("start", "example")
        self.write("one")
        self.git("-C", str(self.origin), "config", "receive.denyCurrentBranch", "refuse")
        self.git("-C", str(self.origin), "config", "core.bare", "false")
        self.git("-C", str(self.origin), "symbolic-ref", "HEAD", "refs/heads/codex/example")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        tip = self.git("rev-parse", "HEAD")
        self.assertNotEqual(tip, self.base)
        self.git("-C", str(self.origin), "config", "core.bare", "true")
        self.invoke("push")
        self.assertEqual(self.git("rev-parse", "origin/codex/example"), tip)
        self.git("commit", "--allow-empty", "-qm", "test(host): add unchecked commit")
        self.invoke("push", success=False)
        self.assertEqual(self.git("rev-parse", "origin/codex/example"), tip)

    def test_unsigned_earlier_commit_blocks_submission(self):
        self.invoke("start", "example")
        self.git("commit", "--allow-empty", "-qm", "test(host): add fixture")
        self.write("new")
        self.assertIn("Signed-off-by", self.invoke("submit", SUBJECT, "--", "new", success=False))
        self.assertFalse(self.git("ls-remote", "origin", "refs/heads/codex/example"))

    def test_parallel_publisher_cannot_be_overwritten(self):
        self.invoke("start", "parallel")
        self.git("switch", "-qc", "other")
        self.git("commit", "--allow-empty", "-qm", "test(host): simulate another checkout")
        other = self.git("rev-parse", "HEAD")
        self.git("push", "-q", "origin", "HEAD:refs/heads/codex/parallel")
        self.git("switch", "-q", "codex/parallel")
        self.write("one")
        self.invoke("submit", SUBJECT, "--", "one", success=False)
        self.assertNotEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("-C", str(self.origin), "rev-parse", "codex/parallel"), other)

    def test_identity_override_prevents_signoff(self):
        self.invoke("start", "identity")
        self.write("new")
        self.env["GIT_COMMITTER_NAME"] = "Override"
        self.assertIn("identity overrides", self.invoke("submit", SUBJECT, "--", "new", success=False))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)


class PullRequestTests(unittest.TestCase):
    def test_pr_and_monitor_never_merge(self):
        template = ROOT / ".github/PULL_REQUEST_TEMPLATE.md"
        with (
            patch.object(contribute.os, "chdir"),
            patch.object(contribute, "current", return_value=("codex/task", "base", "tip")),
            patch.object(contribute, "checked_tip"),
            patch.object(contribute, "remote_tip", return_value="tip"),
            patch.object(contribute, "verify_history"),
            patch.object(contribute, "git", return_value=SUBJECT),
            patch.object(contribute, "run") as command,
        ):
            with patch.object(sys, "argv", ["contribute", "pr", str(template)]):
                contribute.main()
            command.assert_called_once_with("gh", "pr", "create", "--base", "main", "--head",
                                            "codex/task", "--title", SUBJECT, "--body-file", str(template))
            command.reset_mock()
            with patch.object(sys, "argv", ["contribute", "monitor"]):
                contribute.main()
            command.assert_called_once_with("gh", "pr", "checks", "codex/task", "--watch", "--fail-fast")
