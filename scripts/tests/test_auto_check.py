"""Compare automatic selection with the explicit suites and check what a receipt proves."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import auto_check
from ci_affected import CargoGraph
from plan_change import load_change_classes


GRAPH = CargoGraph(
    names_by_id={"c": "flektor-connector-http", "a": "flektor-app-cli", "h": "flektor-contracts"},
    roots_by_id={"c": "connectors/http", "a": "apps/cli", "h": "engine/host-api"},
    ids_by_name={"flektor-connector-http": "c", "flektor-app-cli": "a", "flektor-contracts": "h"},
    reverse_dependencies={"c": frozenset({"a"}), "a": frozenset(), "h": frozenset()},
)
RULES = load_change_classes(ROOT)


def labels(*paths, graph=GRAPH):
    return [command.label.removeprefix("./scripts/check.sh ")
            for command in auto_check.select(paths, graph, RULES).commands]


class SelectionTests(unittest.TestCase):
    def test_documentation_only(self):
        self.assertEqual(labels("docs/guides/a.md", "README.md", "apps/cli/README.md"), ["docs"])
        self.assertEqual(labels("docs/guides/a.md", graph=None), ["docs"])

    def test_rust_selects_affected_packages_and_reverse_dependencies(self):
        self.assertEqual(labels("apps/cli/src/lib.rs"), ["affected flektor-app-cli"])
        self.assertEqual(labels("connectors/http/src/lib.rs"),
                         ["affected flektor-app-cli flektor-connector-http", "api"])

    def test_mixed_changes_take_the_union(self):
        self.assertEqual(labels("apps/cli/src/lib.rs", "docs/a.md"),
                         ["affected --docs flektor-app-cli"])
        self.assertEqual(
            labels("apps/cli/src/lib.rs", "sdk/typescript/packages/sdk/src/index.ts"),
            ["affected flektor-app-cli", "contracts",
             "cd sdk/typescript && bun install --frozen-lockfile",
             "cd sdk/typescript && bun run check"])

    def test_contracts_dependencies_and_public_api_add_their_suites(self):
        self.assertEqual(labels("contracts/1.0.0/a.json"),
                         ["stable", "contracts", "proto-breaking", "generated"])
        self.assertEqual(labels("Cargo.toml"), ["stable", "dependencies", "msrv"])
        public = labels("engine/host-api/src/lib.rs")
        for name in ("api", "semver", "contracts"):
            self.assertIn(name, public)

    def test_global_unknown_and_uncertain_scope_selects_the_full_suite(self):
        self.assertEqual(labels("scripts/internal/plan_change.py"), ["stable", "scripts"])
        self.assertEqual(labels("scripts/tests/test_timing.py"), ["scripts --policy-only"])
        self.assertEqual(labels("scripts/tests/test_check_fast.sh"), ["scripts --policy-only"])
        self.assertEqual(labels(".github/workflows/commit-lint.yml"), ["scripts --policy-only", "security-static"])
        self.assertEqual(labels("unknown/file"), ["stable"])
        self.assertEqual(labels("apps/cli/src/lib.rs", graph=None), ["stable"])
        self.assertEqual(labels("scripts/a.py", "docs/a.md"), ["docs", "scripts --policy-only"])


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "GITHUB_"))}
        env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        environment = patch.dict(os.environ, env, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Fixture Author")
        self.git("config", "user.email", "fixture@example.org")
        self.write(".gitignore", "target/\n")
        self.write("scripts/check.sh", 'echo "test result: ok. 3 passed; 0 failed"\n'
                                       'if [ -e fail ]; then exit 1; fi\n')
        self.commit("initial")
        self.git("switch", "-q", "-c", "fix/a")

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def write(self, name, text="x\n"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-qm", message)

    def auto(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            status = auto_check.main(["--root", str(self.root), "--base", "main", *args])
        return status, output.getvalue()

    def receipt(self):
        return json.loads((self.root / auto_check.RECEIPT).read_text(encoding="utf-8"))

    def test_scope_includes_commits_staged_unstaged_untracked_and_both_sides_of_renames(self):
        self.write("committed.md")
        self.commit("add")
        self.write("staged.md")
        self.git("add", "staged.md")
        self.write("untracked.md")
        self.git("mv", "committed.md", "renamed.md")
        base = self.git("rev-parse", "main")
        self.assertEqual(auto_check.changed_paths(self.root, base),
                         ("committed.md", "renamed.md", "staged.md", "untracked.md"))

    def test_receipt_records_counts_and_survives_only_the_commit_of_the_checked_files(self):
        self.write("a.md")
        status, output = self.auto()
        self.assertEqual(status, 0, output)
        self.assertIn("| `./scripts/check.sh docs` | passed | - |", output)
        self.commit("add")
        self.assertEqual(self.auto("--show")[0], 0)
        self.write("a.md", "changed\n")
        status, output = self.auto("--show")
        self.assertEqual(status, 1)
        self.assertIn("Stale", output)

    def test_submit_can_reuse_a_matching_receipt_and_rechecks_changed_environment(self):
        self.write("notes.md")
        with patch.object(auto_check, "run_command", return_value=("passed", 1)) as command:
            self.assertEqual(self.auto()[0], 0)
            self.assertIn("Reusing successful validation", self.auto("--reuse")[1])
            self.assertEqual(command.call_count, 1)
            with patch.dict(os.environ, {"RUSTFLAGS": "-D warnings"}):
                self.assertEqual(self.auto("--reuse")[0], 0)
            self.assertEqual(command.call_count, 2)
            self.write("notes.md", "revised\n")
            self.assertEqual(self.auto("--reuse")[0], 0)
            self.assertEqual(command.call_count, 3)

    def test_a_later_revision_makes_the_receipt_stale(self):
        self.write("a.md")
        self.auto()
        self.commit("add")
        self.git("commit", "-q", "--allow-empty", "-m", "more")
        self.assertIn("revision changed", self.auto("--show")[1])

    def test_failures_and_test_counts_are_reported(self):
        self.write("scripts/extra.py")
        status, output = self.auto()
        self.assertEqual(status, 0, output)
        self.assertEqual([(item["outcome"], item["tests"]) for item in self.receipt()["commands"]],
                         [("passed", 3), ("passed", 3)])
        self.write("fail")
        status, _ = self.auto()
        self.assertEqual(status, 1)
        self.assertIn("failed", [item["outcome"] for item in self.receipt()["commands"]])

    def test_a_test_suite_that_ran_nothing_is_not_coverage(self):
        self.write("scripts/check.sh", "exit 0\n")
        status, output = self.auto()
        self.assertIn("no tests ran", output)

    def test_checks_that_change_the_tree_leave_a_stale_receipt(self):
        self.write("scripts/check.sh", "echo y >> generated\n")
        status, output = self.auto()
        self.assertEqual(status, 1)
        self.assertIn("files changed", output)

    def test_a_missing_base_blocks_and_a_plan_runs_nothing(self):
        self.write("a.md")
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(auto_check.main(["--root", str(self.root), "--base", "absent"]), 2)
        status, output = self.auto("--plan")
        self.assertEqual(status, 0)
        self.assertIn("pending", output)
        self.assertFalse((self.root / auto_check.RECEIPT).exists())


if __name__ == "__main__":
    unittest.main()
