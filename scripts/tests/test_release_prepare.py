from __future__ import annotations

import subprocess
import unittest
from pathlib import Path

import release_prepare as prepare

ROOT = Path(__file__).resolve().parents[2]
PLENTY = 100 * 2**30


class ReleasePrepareTests(unittest.TestCase):
    def setUp(self) -> None:
        self.commands: list[list[str]] = []
        self.answers: dict[str, tuple[int, str, str]] = {
            name: (0, f"{name} {version}", "") for name, version in prepare.pinned_versions(ROOT).items()
        }

    def run_command(self, command: list[str]) -> subprocess.CompletedProcess[str]:
        self.commands.append(command)
        answer = next((value for key, value in self.answers.items() if key in " ".join(command)), (0, "", ""))
        return subprocess.CompletedProcess(command, *answer)

    def failed(self, find=lambda tool: tool, free: int = PLENTY) -> dict[str, str]:
        checks = prepare.inspect(ROOT, "v0.1.0", self.run_command, find, free)
        return {check.name: check.detail for check in checks if not check.passed}

    def test_a_ready_computer_runs_only_read_only_commands(self) -> None:
        self.assertEqual(self.failed(), {})
        for command in self.commands:
            line = " ".join(command)
            with self.subTest(line):
                self.assertTrue(
                    command[1:] in (["--version"], ["status", "--porcelain"]) or "scripts/internal/" in command[1]
                )
                self.assertNotRegex(line, r"publish\b(?!_plugin_packages\.py --check)|push|upload|sign|--write")

    def test_each_problem_is_reported_with_its_reason(self) -> None:
        self.answers["git status"] = (0, " M file", "")
        self.answers["bun"] = (0, "bun 0.0.1", "")
        self.answers["changelog.py"] = (1, "", "first line\nchangelog: v0.1.0 is stale\n")

        failed = self.failed(find=lambda tool: None if tool == "docker" else tool, free=2**30)

        self.assertEqual(set(failed), {"clean source", "bun", "changelog", "docker", "free disk space"})
        self.assertEqual(failed["changelog"], "changelog: v0.1.0 is stale")
        self.assertIn("0.0.1, needs", failed["bun"])

    def test_the_summary_names_the_targets_and_the_next_command(self) -> None:
        triples = prepare.targets(ROOT)
        self.assertEqual(len(triples), 6)
        self.assertIn("next run ./scripts/check.sh", prepare.render([prepare.Check("a", True, "")], triples, "v0.1.0"))
        self.assertIn("1 of 1 checks failed", prepare.render([prepare.Check("a", False, "x")], triples, "v0.1.0"))

    def test_every_gate_names_an_existing_script(self) -> None:
        for command in prepare.gates("v0.1.0").values():
            self.assertTrue((ROOT / command[1]).is_file(), command[1])


if __name__ == "__main__":
    unittest.main()
