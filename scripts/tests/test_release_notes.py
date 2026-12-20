from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from release_notes_builder import ReleaseNotesBuilder
from release_versioning import ReleaseVersions
from release_test_support import ReleaseRepositoryFixture


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ReleaseNotesBuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.repository = ReleaseRepositoryFixture()
        ReleaseVersions(self.repository.root).set("2.0.0")
        self.builder = ReleaseNotesBuilder(self.repository.root)

    def tearDown(self) -> None:
        self.repository.cleanup()

    def test_release_notes_require_a_changelog_section(self) -> None:
        # Arrange
        changelog = self.repository.root / "CHANGELOG.md"
        changelog.write_text("# Changelog\n", encoding="utf-8")

        # Act
        missing_section = self.builder.errors("2.0.0")
        changelog.write_text(
            "# Changelog\n\n## 2.0.0\n\n### Breaking changes\n\n"
            "- **feat(sdk):** change the public package (`abc12345`)\n",
            encoding="utf-8",
        )
        # Assert
        self.assertTrue(any("2.0.0" in error for error in missing_section))
        self.assertEqual(self.builder.errors("2.0.0"), [])

    def test_release_notes_include_summary_artifacts_installation_verification_and_changelog(
        self,
    ) -> None:
        # Arrange
        version = "2.0.0"

        # Act
        notes = self.builder.render(version)

        # Assert
        self.assertIn("## Summary", notes)
        self.assertIn("@flektor-io/sdk", notes)
        self.assertIn("| contract | `Flektor contract bundle` | `1.0.0` |", notes)
        self.assertIn("| cargo | `flektor-plugin-sdk` | `2.0.0` |", notes)
        self.assertIn("cargo add flektor-sdk@2.0.0", notes)
        self.assertIn("npm install @flektor-io/sdk@2.0.0", notes)
        self.assertNotIn("flektor-host-api", notes)
        self.assertIn("./scripts/check.sh", notes)
        self.assertIn("CHANGELOG.md#2.0.0", notes)
        self.assertIn("change the public package", notes)

    def test_release_notes_are_deterministic_and_do_not_publish_or_access_network(self) -> None:
        # Arrange
        version = "2.0.0"

        # Act
        with patch("subprocess.run", side_effect=AssertionError("release notes must not publish")):
            with patch(
                "socket.create_connection",
                side_effect=AssertionError("network is disabled"),
            ):
                first = self.builder.render(version)
                second = self.builder.render(version)

        # Assert
        self.assertEqual(first, second)

    def test_release_notes_report_independent_rust_contract_versions(self) -> None:
        # Arrange
        versions = ReleaseVersions(self.repository.root)
        versions.set_product("flektor-plugin-sdk", "1.3.0")

        # Act
        notes = self.builder.render("2.0.0")

        # Assert
        self.assertIn("| cargo | `flektor-plugin-sdk` | `1.3.0` |", notes)
        self.assertNotIn("flektor-host-api", notes)

    def test_release_artifact_inventory_includes_each_native_runtime_target(self) -> None:
        # Arrange
        support = json.loads(
            (REPOSITORY_ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        builder = ReleaseNotesBuilder(REPOSITORY_ROOT)

        # Act
        artifacts = builder._artifacts(support["sdkVersion"])
        runtime_artifacts = [item for item in artifacts if item["ecosystem"] == "runtime"]

        # Assert
        targets = [target for target in support["targets"] if target.get("release", True)]
        artifact_profile = support["artifact"]["profile"]
        self.assertEqual(len(runtime_artifacts), len(targets))
        self.assertEqual(
            {item["name"] for item in runtime_artifacts},
            {
                f"flektor-native-host-{target['triple']}-{artifact_profile}.zip"
                for target in targets
            },
        )
        self.assertTrue(
            all(f"gh release download v{support['sdkVersion']}" in item["install"] for item in runtime_artifacts)
        )
        self.assertTrue(all("bridge-manifest.json" in item["verify"] for item in runtime_artifacts))

    def test_missing_changelog_is_reported_without_claiming_there_are_no_breaking_changes(
        self,
    ) -> None:
        # Arrange
        (self.repository.root / "CHANGELOG.md").unlink()

        # Act
        notes = self.builder.render("2.0.0")

        # Assert
        self.assertIn("CHANGELOG.md is unavailable; breaking changes were not inspected.", notes)


if __name__ == "__main__":
    unittest.main()
