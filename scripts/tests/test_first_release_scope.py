from __future__ import annotations

import re
import tempfile
import unittest
from pathlib import Path

from check_first_release_scope import ReleaseScopeChecker

ROOT = Path(__file__).resolve().parents[2]


class FirstReleaseScopeTests(unittest.TestCase):
    def test_release_scope_matches_prd_and_source_manifests(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)

        # Act
        errors = checker.check()

        # Assert
        self.assertEqual(errors, [])

    def test_scope_checker_rejects_a_missing_release_target(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)
        plan = checker._load_plan()
        self.assertIsNotNone(plan)
        plan["runtimeTargets"].pop()

        # Act
        checker._compare("runtimeTargets", plan, checker._runtime_targets(), "native runtime targets")

        # Assert
        self.assertTrue(any("native runtime targets" in error for error in checker.errors))

    def test_first_release_runtime_targets_match_every_released_sdk_target(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        # Act
        selected = checker._runtime_targets()
        host_targets = {
            item["triple"]
            for item in host["targets"]
            if item.get("release", True)
        }

        # Assert
        self.assertEqual(set(selected), host_targets)
        self.assertEqual(len(selected), 6)
        self.assertEqual(
            set(selected),
            {
                "aarch64-apple-darwin",
                "x86_64-unknown-linux-gnu",
                "aarch64-unknown-linux-gnu",
                "x86_64-unknown-linux-musl",
                "aarch64-unknown-linux-musl",
                "x86_64-pc-windows-msvc",
            },
        )

    def test_sdk_supported_targets_match_released_inventory(self) -> None:
        checker = ReleaseScopeChecker(ROOT)
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        self.assertIsNotNone(host)
        released = {
            item["triple"]
            for item in host["targets"]
            if item.get("release", True)
        }
        conformance = checker._read_json("sdk/metadata/conformance/native-bridge-conformance.json")
        source = (ROOT / "sdk/typescript/packages/sdk/src/native-host-package.ts").read_text(
            encoding="utf-8"
        )
        match = re.search(
            r"NATIVE_BRIDGE_SUPPORTED_TARGETS\s*=\s*\[(.*?)\]\s*as const",
            source,
            re.DOTALL,
        )
        self.assertIsNotNone(match)
        supported = set(re.findall(r"'([^']+)'", match.group(1)))

        self.assertEqual(supported, released)
        self.assertIsNotNone(conformance)
        self.assertEqual(set(conformance["supportedTargets"]), released)
        self.assertNotIn("aarch64-pc-windows-msvc", supported)
        self.assertNotIn("x86_64-apple-darwin", supported)

    def test_first_release_registry_allowlist_contains_sdk_and_native_runtime_packages(self) -> None:
        checker = ReleaseScopeChecker(ROOT)

        self.assertEqual(
            checker._sdk_products(),
            [
                "@flektor-io/runtime-darwin-arm64",
                "@flektor-io/runtime-linux-arm64-gnu",
                "@flektor-io/runtime-linux-arm64-musl",
                "@flektor-io/runtime-linux-x64-gnu",
                "@flektor-io/runtime-linux-x64-musl",
                "@flektor-io/runtime-win32-x64-msvc",
                "@flektor-io/sdk",
            ],
        )

    def test_user_guide_deferred_capability_announcement_is_rejected(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "README.md").write_text(
                "Install an MCP server to query workflow state.\n", encoding="utf-8"
            )
            (root / "docs/guides").mkdir(parents=True)
            (root / "docs/getting-started").mkdir(parents=True)
            checker = ReleaseScopeChecker(root)

            # Act
            checker._check_guide_claims()

            # Assert
            self.assertEqual(
                checker.errors,
                ["Deferred capability announced in README.md:1"],
            )

    def test_user_guide_can_state_that_a_deferred_capability_is_unavailable(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "README.md").write_text(
                "The MCP server is deferred for version 1.0.\n", encoding="utf-8"
            )
            (root / "docs/guides").mkdir(parents=True)
            (root / "docs/getting-started").mkdir(parents=True)
            checker = ReleaseScopeChecker(root)

            # Act
            checker._check_guide_claims()

            # Assert
            self.assertEqual(checker.errors, [])


if __name__ == "__main__":
    unittest.main()
