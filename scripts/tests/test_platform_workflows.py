from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from ci_platform_paths import PlatformPaths

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
MATRIX_ENTRY = re.compile(r"-\s+os:\s*(?P<os>\S+)\s+target:\s*(?P<target>\S+)")


class WorkflowMatrix:
    """Runner and target pairs declared in a workflow's `include:` matrix."""

    def __init__(self, name: str) -> None:
        text = (WORKFLOWS / name).read_text(encoding="utf-8")
        self.entries = {match["target"]: match["os"] for match in MATRIX_ENTRY.finditer(text)}


class NativeHostSupport:
    """Runner declared for each target in `sdk/metadata/inventory/native-host-support.json`."""

    def __init__(self) -> None:
        support = json.loads((ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
        self.runners = {target["triple"]: target["runner"] for target in support["targets"]}


class PlatformWorkflowMatrixTests(unittest.TestCase):
    def test_native_host_support_json_runners_match_workflow_matrix(self) -> None:
        # Arrange
        support = NativeHostSupport()
        nightly = WorkflowMatrix("platforms-nightly.yml")
        pull_request = WorkflowMatrix("platforms-pr.yml")

        # Act
        nightly_mismatches = {t: o for t, o in nightly.entries.items() if support.runners.get(t) != o}
        pr_mismatches = {t: o for t, o in pull_request.entries.items() if support.runners.get(t) != o}

        # Assert
        self.assertEqual(
            set(nightly.entries),
            {
                "aarch64-apple-darwin",
                "x86_64-apple-darwin",
                "x86_64-unknown-linux-gnu",
                "x86_64-pc-windows-msvc",
            },
        )
        self.assertEqual(set(pull_request.entries), {"aarch64-apple-darwin", "x86_64-pc-windows-msvc"})
        self.assertEqual(nightly_mismatches, {})
        self.assertEqual(pr_mismatches, {})

    def test_workflows_pin_the_repository_toolchain(self) -> None:
        # Arrange
        toolchain = re.search(r'channel\s*=\s*"([^"]+)"', (ROOT / "rust-toolchain.toml").read_text())

        # Act
        pinned = {
            name: toolchain is not None and toolchain.group(1) in (WORKFLOWS / name).read_text()
            for name in ("platforms-nightly.yml", "platforms-pr.yml")
        }

        # Assert
        self.assertEqual(pinned, {"platforms-nightly.yml": True, "platforms-pr.yml": True})

    def test_reduced_platform_pr_job_publishes_duration_and_enforces_the_budget(self) -> None:
        # Arrange
        workflow = (WORKFLOWS / "platforms-pr.yml").read_text(encoding="utf-8")
        platform_job = workflow.split("  platforms-pr:\n", maxsplit=1)[1]

        # Act
        has_budget = "timeout-minutes: 25" in platform_job
        publishes_duration = "- name: Publish job duration" in platform_job
        selects_on_changes = "needs.changes.outputs.relevant == 'true'" in platform_job

        # Assert
        self.assertTrue(has_budget)
        self.assertTrue(publishes_duration)
        self.assertTrue(selects_on_changes)


class PlatformPathsTests(unittest.TestCase):
    def test_native_host_cli_plugin_and_secret_paths_run_the_platform_job(self) -> None:
        # Arrange
        changes = (
            "apps/cli/src/context.rs",
            "apps/loopback/src/lib.rs",
            "infrastructure/secrets/file/src/lib.rs",
            "plugins/manager/src/manager/manifest.rs",
            "connectors/shell/provider/src/lib.rs",
            "src/host/internal.rs",
            "sdk/metadata/inventory/native-host-support.json",
            "scripts/release/package_native_hosts.py",
            ".github/workflows/platforms-pr.yml",
        )

        # Act
        outcomes = [PlatformPaths([path]).relevant() for path in changes]

        # Assert
        self.assertTrue(all(outcomes))

    def test_unrelated_paths_skip_the_platform_job(self) -> None:
        # Arrange
        paths = PlatformPaths(("docs/reference/glossary.md", "engine/host-api/src/domain/mod.rs", "sdk/rust/src/lib.rs"))

        # Act
        relevant = paths.relevant()

        # Assert
        self.assertFalse(relevant)

    def test_windows_style_separators_are_normalized_before_matching(self) -> None:
        # Arrange
        paths = PlatformPaths(("apps\\cli\\src\\lib.rs",))

        # Act
        relevant = paths.relevant()

        # Assert
        self.assertTrue(relevant)

    def test_an_unknown_change_set_fails_open(self) -> None:
        # Arrange
        paths = PlatformPaths(())

        # Act
        relevant = paths.relevant()

        # Assert
        self.assertTrue(relevant)



class SandboxKernelGateTests(unittest.TestCase):
    def setUp(self) -> None:
        workflow = yaml.safe_load((WORKFLOWS / "rust-quality.yml").read_text(encoding="utf-8"))
        steps = workflow["jobs"]["sandbox-enforcement"]["steps"]
        self.steps = {step["name"]: step for step in steps if "name" in step}
        self.probe = self.steps["Probe Linux kernel capabilities"]

    def run_probe(self, report: str) -> tuple[int, str, str]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cargo = root / "cargo"
            cargo.write_text(f"#!/bin/sh\necho '{report}'\n", encoding="utf-8")
            cargo.chmod(0o755)
            output = root / "output"
            output.touch()
            result = subprocess.run(
                ["bash", "-c", self.probe["run"]],
                env={
                    **os.environ,
                    **self.probe["env"],
                    "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                    "RUNNER_TEMP": directory,
                    "GITHUB_OUTPUT": str(output),
                    "GITHUB_STEP_SUMMARY": str(root / "summary"),
                },
                capture_output=True,
                text=True,
            )
            return result.returncode, output.read_text(encoding="utf-8"), result.stdout

    def test_recent_kernel_runs_the_enforcement_tests(self) -> None:
        # Act
        status, output, log = self.run_probe("Landlock ABI: 10")

        # Assert
        self.assertEqual((status, output), (0, "enforcement=true\n"))
        self.assertNotIn("virtual machine", log)
        self.assertEqual(
            self.steps["Run ignored sandbox enforcement tests"]["if"],
            "steps.kernel.outputs.enforcement == 'true'",
        )

    def test_old_kernel_runs_the_enforcement_tests_in_a_virtual_machine(self) -> None:
        # Arrange
        guest = self.steps["Run ignored sandbox enforcement tests in a virtual machine"]

        # Act
        status, output, log = self.run_probe("Landlock ABI: 8")

        # Assert
        self.assertEqual((status, output), (0, "enforcement=false\n"))
        self.assertIn("this kernel has 8", log)
        self.assertEqual(guest["if"], "steps.kernel.outputs.enforcement == 'false'")
        self.assertEqual(guest["uses"], "./.github/actions/landlock-vm")

    def test_unknown_kernel_support_fails_the_job(self) -> None:
        # Act
        status, output, _ = self.run_probe("Landlock ABI: unavailable (unsupported)")

        # Assert
        self.assertEqual((status, output), (1, ""))

    def test_gate_uses_the_abi_that_the_product_requires(self) -> None:
        # Arrange
        source = (ROOT / "plugins/api/src/sandbox_linux.rs").read_text(encoding="utf-8")

        # Act
        required = re.search(r"^const REQUIRED_LANDLOCK_ABI: i32 = (\d+);", source, re.MULTILINE)

        # Assert
        guest = self.steps["Run ignored sandbox enforcement tests in a virtual machine"]
        self.assertEqual(self.probe["env"]["REQUIRED_LANDLOCK_ABI"], required.group(1))
        self.assertEqual(guest["with"]["required-landlock-abi"], required.group(1))


if __name__ == "__main__":
    unittest.main()
