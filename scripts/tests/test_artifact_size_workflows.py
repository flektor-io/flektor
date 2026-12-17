from __future__ import annotations

import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]


class ArtifactSizeWorkflowTests(unittest.TestCase):
    def test_sdk_quality_measures_one_bridge_and_both_wasm_packages_on_pull_requests(self) -> None:
        # Arrange
        workflow = yaml.safe_load((ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8"))
        job = workflow["jobs"]["sdk-size"]
        commands = "\n".join(str(step) for step in job["steps"])
        uploaded = [
            step.get("with", {}).get("name")
            for step in job["steps"]
            if str(step.get("uses", "")).startswith("actions/upload-artifact@")
        ]

        # Act
        uses_single_linux_target = "x86_64-unknown-linux-gnu" in commands and "--profile sdk-pr" in commands

        # Assert
        self.assertEqual(job["needs"], ["changes", "package-native-bridge"])
        self.assertTrue(uses_single_linux_target)
        self.assertIn("cargo bloat", commands)
        self.assertIn("wasm_size_report.py", commands)
        self.assertIn("Install Binaryen wasm-opt 133", commands)
        self.assertIn("--profile release-size", commands)
        self.assertIn("generate:wasm-kernel", commands)
        self.assertIn("bun --cwd packages/kernel run build", commands)
        self.assertIn("bun --cwd packages/kernel run check:wasm", commands)
        self.assertIn("artifact-sizes.md", commands)
        self.assertEqual(uploaded, ["sdk-size-report"])

    def test_release_measures_all_staged_packages_and_uploads_reports(self) -> None:
        # Arrange
        workflow = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))
        validate_commands = "\n".join(
            step.get("run", "") for step in workflow["jobs"]["validate"]["steps"]
        )
        validate_uploads = [
            step.get("with", {}).get("name")
            for step in workflow["jobs"]["validate"]["steps"]
            if str(step.get("uses", "")).startswith("actions/upload-artifact@")
        ]
        supply_chain = workflow["jobs"]["supply-chain"]
        supply_chain_commands = "\n".join(
            step.get("run", "") for step in supply_chain["steps"]
        )
        uploaded = [
            step.get("with", {}).get("name")
            for step in supply_chain["steps"]
            if str(step.get("uses", "")).startswith("actions/upload-artifact@")
        ]
        downloaded = [
            step.get("with", {}).get("name")
            for step in supply_chain["steps"]
            if str(step.get("uses", "")).startswith("actions/download-artifact@")
        ]

        # Act
        rust_package_entries = (
            "flektor-plugin-sdk:plugins/api/Cargo.toml",
            "flektor-contracts:engine/host-api/Cargo.toml",
            "flektor-core:engine/core/Cargo.toml",
            "flektor-runtime:engine/runtime/Cargo.toml",
            "flektor-host:hosting/Cargo.toml",
            "flektor-sdk:sdk/rust/Cargo.toml",
        )
        stages_all_package_families = (
            "for package_entry in" in validate_commands
            and all(item in validate_commands for item in rust_package_entries)
            and all(
                item in validate_commands
                for item in (
                    "npm pack",
                    "sdk/typescript/packages/sdk/dist/wasm",
                    "sdk/typescript/packages/kernel/dist/wasm",
                    "native-crates.txt",
                    "flektorctl-crates.txt",
                )
            )
        )

        # Assert
        self.assertTrue(stages_all_package_families)
        self.assertIn(
            "cargo bloat --release --crates -n 40 --package flektor-app-cli --bin flektorctl",
            validate_commands,
        )
        self.assertIn(
            "cp target/size-inputs/composition/flektorctl-crates.txt target/size-report/",
            supply_chain_commands,
        )
        self.assertIn("release-size-inputs", validate_uploads)
        self.assertIn("release-size-inputs", downloaded)
        self.assertIn("--profile release", supply_chain_commands)
        self.assertIn("--check", supply_chain_commands)
        self.assertIn("GITHUB_STEP_SUMMARY", supply_chain_commands)
        self.assertIn("release-size-report", uploaded)


if __name__ == "__main__":
    unittest.main()
