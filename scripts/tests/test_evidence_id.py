import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "internal" / "evidence_id.py"
SPEC = importlib.util.spec_from_file_location("evidence_id", SCRIPT)
evidence_id = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = evidence_id
SPEC.loader.exec_module(evidence_id)


class EvidenceIdentityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.repository = Path(self.temporary.name)
        self.run_git("init", "--quiet")
        self.run_git("config", "user.name", "Evidence Test")
        self.run_git("config", "user.email", "evidence@example.invalid")
        (self.repository / "tracked.txt").write_text("initial\n", encoding="utf-8")
        self.run_git("add", "tracked.txt")
        self.run_git("commit", "--quiet", "-m", "initial")

    def tearDown(self):
        self.temporary.cleanup()

    def run_git(self, *arguments):
        return subprocess.run(
            ["git", "-C", str(self.repository), *arguments],
            check=True,
            capture_output=True,
        )

    def digest(self):
        return evidence_id.evidence_identity(self.repository)["tree_digest"]

    def test_digest_is_stable_for_an_unchanged_tree(self):
        self.assertEqual(self.digest(), self.digest())

    def test_tracked_content_changes_the_digest(self):
        before = self.digest()
        (self.repository / "tracked.txt").write_text("changed\n", encoding="utf-8")

        self.assertNotEqual(before, self.digest())

    def test_untracked_file_changes_the_digest_and_count(self):
        before = evidence_id.evidence_identity(self.repository)
        (self.repository / "new.txt").write_text("untracked\n", encoding="utf-8")
        after = evidence_id.evidence_identity(self.repository)

        self.assertNotEqual(before["tree_digest"], after["tree_digest"])
        self.assertEqual(after["untracked"], 1)
        self.assertTrue(after["dirty"])

    def test_ignored_file_does_not_change_the_digest(self):
        (self.repository / ".gitignore").write_text("ignored.txt\n", encoding="utf-8")
        self.run_git("add", ".gitignore")
        self.run_git("commit", "--quiet", "-m", "ignore generated output")
        before = self.digest()
        (self.repository / "ignored.txt").write_text("ignored\n", encoding="utf-8")

        self.assertEqual(before, self.digest())
        self.assertEqual(evidence_id.evidence_identity(self.repository)["untracked"], 0)

    def test_head_change_changes_the_digest_even_when_clean(self):
        before = evidence_id.evidence_identity(self.repository)
        (self.repository / "second.txt").write_text("committed\n", encoding="utf-8")
        self.run_git("add", "second.txt")
        self.run_git("commit", "--quiet", "-m", "second")
        after = evidence_id.evidence_identity(self.repository)

        self.assertNotEqual(before["head"], after["head"])
        self.assertNotEqual(before["tree_digest"], after["tree_digest"])
        self.assertFalse(after["dirty"])

    def test_command_outputs_valid_json_and_leaves_the_tree_unchanged(self):
        before = self.run_git("status", "--porcelain", "-z").stdout
        index_before = (self.repository / ".git" / "index").read_bytes()
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--repository", str(self.repository)],
            capture_output=True,
            check=True,
            text=True,
        )
        index_after = (self.repository / ".git" / "index").read_bytes()
        after = self.run_git("status", "--porcelain", "-z").stdout
        value = json.loads(result.stdout)

        self.assertEqual(before, after)
        self.assertEqual(index_before, index_after)
        self.assertEqual(value["formatVersion"], 1)
        self.assertRegex(value["head"], r"^[0-9a-f]{40}$")
        self.assertRegex(value["tree_digest"], r"^sha256:[0-9a-f]{64}$")
        self.assertIn("toolchain", value)
        self.assertIn("host", value)
        self.assertEqual(value["changed"], 0)
        self.assertEqual(value["untracked"], 0)
        self.assertFalse(value["dirty"])


if __name__ == "__main__":
    unittest.main()
