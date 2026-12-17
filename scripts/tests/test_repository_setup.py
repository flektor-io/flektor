import contextlib
import io
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INTERNAL = ROOT / "scripts" / "internal"
sys.path.insert(0, str(INTERNAL))

import check_env
from generated_scopes import ScopeSelector
from regen_affected import RegenAffected


class EnvironmentCheckTests(unittest.TestCase):
    def test_disk_inventory_suite_requires_git_and_python(self):
        tools = {tool.name: tool for tool in check_env.EnvironmentCheck().tools()}

        self.assertIn("disk", tools["Git"].suites)
        self.assertIn("disk", tools["Python"].suites)
        self.assertNotIn("disk", tools["Rust compiler"].suites)

    def test_evidence_suite_requires_git_and_python(self):
        tools = {tool.name: tool for tool in check_env.EnvironmentCheck().tools()}

        self.assertIn("evidence", tools["Git"].suites)
        self.assertIn("evidence", tools["Python"].suites)
        self.assertNotIn("evidence", tools["Rust compiler"].suites)

    def test_plan_suite_requires_git_python_and_cargo_metadata(self):
        tools = {tool.name: tool for tool in check_env.EnvironmentCheck().tools()}

        for tool in ("Git", "Python", "Rust compiler", "Cargo"):
            with self.subTest(tool=tool):
                self.assertIn("plan", tools[tool].suites)
        self.assertNotIn("plan", tools["Bun"].suites)
        self.assertNotIn("plan", tools["Rustup"].suites)
        self.assertNotIn("plan", tools["Active Rust toolchain"].suites)

    def test_stable_requires_clang_for_the_wasm_target(self):
        # Arrange
        tools = check_env.EnvironmentCheck().tools()

        # Act
        clang = next(tool for tool in tools if tool.name == "Clang WebAssembly compiler")

        # Assert
        self.assertEqual(clang.commands, (("clang", "--version"),))
        self.assertIn("stable", clang.suites)

    def test_env_check_reports_missing_low_and_correct_versions_and_blocked_suites(self):
        # Arrange
        requirement = check_env.ToolRequirement(
            name="Example tool",
            commands=(("example-tool", "--version"),),
            mode="version",
            expected="2.0.0",
            comparison="minimum",
            version_pattern=r"example-tool (?P<version>\d+\.\d+\.\d+)",
            suites=("fast", "stable"),
            installation={"macos": "install example-tool", "linux": "install example-tool"},
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary_dir = root / "bin"
            binary_dir.mkdir()
            checker = check_env.EnvironmentCheck(root=root, search_path=str(binary_dir))

            # Act
            missing = checker.probe(requirement)
            (binary_dir / "example-tool").write_text(
                "#!/bin/sh\nprintf 'example-tool 1.9.9\\n'\n", encoding="utf-8"
            )
            (binary_dir / "example-tool").chmod(0o755)
            low = checker.probe(requirement)
            (binary_dir / "example-tool").write_text(
                "#!/bin/sh\nprintf 'example-tool 2.1.0\\n'\n", encoding="utf-8"
            )
            (binary_dir / "example-tool").chmod(0o755)
            correct = checker.probe(requirement)
            report = checker.report((missing, low, correct), suite="stable")

        # Assert
        self.assertFalse(missing.ready)
        self.assertFalse(low.ready)
        self.assertTrue(correct.ready)
        self.assertEqual(check_env.EnvironmentCheck.exit_code((missing,), "stable"), 1)
        self.assertEqual(check_env.EnvironmentCheck.exit_code((missing,), "docs"), 0)
        self.assertIn("Blocked suites: fast, stable", report)
        self.assertIn("1.9.9", report)
        self.assertIn("expected >= 2.0.0", report)

class RepositorySetupTests(unittest.TestCase):
    def test_readme_documents_repository_tool_requirements(self):
        # Arrange
        guide = (ROOT / "docs/development/README.md").read_text(encoding="utf-8")

        # Act
        has_python_floor = re.search(r"Python\s+3\.11 or newer", guide) is not None
        has_env_command = "./scripts/check.sh env" in guide
        has_devcontainer = "../.devcontainer/devcontainer.json" in guide

        # Assert
        self.assertTrue(has_python_floor)
        self.assertTrue(has_env_command)
        self.assertTrue(has_devcontainer)

    def test_devcontainer_keeps_the_repository_toolchain_current(self):
        # Arrange
        configuration = json.loads(
            (ROOT / ".devcontainer" / "devcontainer.json").read_text(encoding="utf-8")
        )
        workflow = (ROOT / ".github" / "workflows" / "devcontainer.yml").read_text(
            encoding="utf-8"
        )
        dockerfile = (ROOT / ".devcontainer" / "Dockerfile").read_text(encoding="utf-8")

        # Act
        post_create = configuration.get("postCreateCommand")
        builds_and_checks = "docker build" in workflow and "./scripts/check.sh stable" in workflow
        manual_only = "workflow_dispatch:" in workflow and "schedule:" not in workflow

        # Assert
        self.assertEqual(post_create, "cargo fetch --locked && ./scripts/check.sh env")
        self.assertTrue(builds_and_checks)
        self.assertTrue(manual_only)
        self.assertIn("cargo fetch --locked", workflow)
        self.assertIn("sh -c", workflow)
        self.assertNotIn("bash -lc", workflow)
        self.assertIn(
            "cargo install cargo-about --version 0.9.2 --locked --features cli", dockerfile
        )
        self.assertIn("ENV CARGO_BUILD_JOBS=2", dockerfile)
        for pin in ("FROM rust:1.100.1-bookworm", "PyYAML==6.0.4", "osv-scanner"):
            with self.subTest(pin=pin):
                self.assertIn(pin, dockerfile)

    def test_development_table_commands_exist_in_check_help(self):
        # Arrange
        guide = (ROOT / "docs" / "development" / "README.md").read_text(encoding="utf-8")
        help_result = subprocess.run(
            ["./scripts/check.sh", "--help"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        suites = set(re.findall(r"^  ([a-z][a-z0-9-]*)\s", help_result.stdout, re.MULTILINE))
        commands = re.findall(r"`\./scripts/check\.sh(?: ([a-z][a-z0-9-]*))?[^`]*`", guide)

        # Act
        documented_suites = {suite or "stable" for suite in commands}

        # Assert
        self.assertTrue(commands)
        self.assertTrue(documented_suites <= suites, documented_suites - suites)


class RepositoryHygieneTests(unittest.TestCase):
    def test_regen_selects_only_the_scopes_affected_by_the_diff(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(root),
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.com",
                    "commit",
                    "--allow-empty",
                    "-m",
                    "baseline",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            changed_contract = root / "contracts" / "1.0.0" / "schema.json"
            changed_contract.parent.mkdir(parents=True)
            changed_contract.write_text("{}\n", encoding="utf-8")
            output = io.StringIO()

            # Act
            scopes = ScopeSelector(root).from_git()
            with contextlib.redirect_stdout(output):
                planned_scopes = RegenAffected(root).run(dry_run=True)

        # Assert
        self.assertEqual(scopes, ("contracts",))
        self.assertEqual(planned_scopes, ("contracts",))
        self.assertIn("verify contracts", output.getvalue())
        self.assertNotIn("verify public API", output.getvalue())


if __name__ == "__main__":
    unittest.main()
