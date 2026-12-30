from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from release_versioning import ReleaseManifest, ReleaseVersionError, ReleaseVersions, VersionMapping
from release_notes_builder import ReleaseNotesBuilder
from release_test_support import ReleaseRepositoryFixture


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ReleaseVersionsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.repository = ReleaseRepositoryFixture()
        self.versions = ReleaseVersions(self.repository.root)

    def tearDown(self) -> None:
        self.repository.cleanup()

    def test_crlf_reads_and_writes_preserve_line_endings_and_no_final_newline(self) -> None:
        paths = {self.repository.root / item.path for item in self.versions.manifests()}
        for path in paths:
            text = path.read_text(encoding="utf-8").rstrip("\n")
            path.write_bytes(text.replace("\n", "\r\n").encode())
        before = {path: path.read_bytes() for path in paths}
        self.assertEqual(self.versions.check(), [])
        self.assertEqual(self.versions.set("1.2.3"), [])
        self.assertEqual(before, {path: path.read_bytes() for path in paths})
        self.versions.set("1.2.4")
        self.assertEqual(self.versions.check(tag="v1.2.4"), [])
        self.assertTrue(self.versions.check(tag="v1.2.3"))
        for path in paths:
            contents = path.read_bytes()
            self.assertNotIn(b"\n", contents.replace(b"\r\n", b""))
            self.assertFalse(contents.endswith(b"\n"))

    def test_archive_version_matches_owner_and_rejects_duplicate_fields(self) -> None:
        root = self.repository.root
        relative = "sdk/rust/Cargo.toml"
        self.assertEqual(ReleaseManifest.package_version(root, relative, "flektor-sdk"), "1.2.3")
        with self.assertRaises(ReleaseVersionError):
            ReleaseManifest.package_version(root, relative, "other")
        manifest = root / relative
        manifest.write_text('[package]\nname="flektor-sdk"\nversion="1.2.3"\nversion="2.0.0"', encoding="utf-8")
        with self.assertRaises(ReleaseVersionError):
            ReleaseManifest.package_version(root, relative, "flektor-sdk")

    def test_check_reports_the_manifest_whose_version_differs(self) -> None:
        # Arrange
        mismatches = (
            ("Cargo.toml", 'version = "1.2.3"', 'version = "1.3.0"'),
            (
                "sdk/typescript/packages/sdk/package.json",
                '"version": "1.2.3"',
                '"version": "1.3.0"',
            ),
        )
        observed_errors = []

        # Act
        for relative_path, current, replacement in mismatches:
            path = self.repository.root / relative_path
            before = path.read_text(encoding="utf-8")
            path.write_text(before.replace(current, replacement, 1), encoding="utf-8")
            observed_errors.append((relative_path, self.versions.check()))
            path.write_text(before, encoding="utf-8")

        # Assert
        for relative_path, errors in observed_errors:
            with self.subTest(path=relative_path):
                if relative_path == "Cargo.toml":
                    self.assertTrue(any("version group sdk" in error for error in errors))
                else:
                    self.assertTrue(
                        any(relative_path in error and "1.3.0" in error for error in errors)
                    )

    def test_check_rejects_a_tag_that_does_not_match_the_version(self) -> None:
        # Arrange
        tag = "v1.2.4"

        # Act
        errors = self.versions.check(tag=tag)

        # Assert
        self.assertTrue(
            any(
                "v1.2.4" in error and "flektor-sdk" in error and "1.2.3" in error
                for error in errors
            )
        )

    def test_check_rejects_a_workspace_dependency_version_mismatch(self) -> None:
        # Arrange
        path = self.repository.root / "Cargo.toml"
        path.write_text(
            path.read_text().replace(
                'flektor-sdk = { path = "sdk/rust", version = "1.2.3" }',
                'flektor-sdk = { path = "sdk/rust", version = "1.2.4" }',
            ),
            encoding="utf-8",
        )

        # Act
        errors = self.versions.check()

        # Assert
        self.assertTrue(
            any("workspace.dependencies.flektor-sdk.version" in error for error in errors)
        )

    def test_only_plugin_contract_is_independently_versioned(self) -> None:
        # Arrange
        self.versions.set_product("flektor-plugin-sdk", "1.3.0")
        with self.assertRaisesRegex(ReleaseVersionError, "not registered exactly once"):
            self.versions.set_product("flektor-contracts", "1.1.0")

        # Act
        errors = self.versions.check(tag="v1.2.3")

        # Assert
        self.assertEqual(errors, [])
        self.assertIn(
            'version = "1.3.0"',
            (self.repository.root / "plugins/api/Cargo.toml").read_text(),
        )
        self.assertIn('flektor-contracts = { path = "engine/host-api", version = "1.2.3" }',
                      (self.repository.root / "Cargo.toml").read_text())

    def test_independent_contract_dependency_version_must_match_its_artifact(self) -> None:
        # Arrange
        self.versions.set_product("flektor-plugin-sdk", "1.3.0")
        path = self.repository.root / "Cargo.toml"
        contents = path.read_text(encoding="utf-8")
        path.write_text(
            contents.replace(
                'flektor-plugin-api = { package = "flektor-plugin-sdk", path = "plugins/api", version = "1.3.0" }',
                'flektor-plugin-api = { package = "flektor-plugin-sdk", path = "plugins/api", version = "1.2.3" }',
            ),
            encoding="utf-8",
        )

        # Act
        errors = self.versions.check()

        # Assert
        self.assertTrue(any("flektor-plugin-sdk requires 1.3.0" in error for error in errors))

    def test_check_requires_the_published_sdk_workspace_dependency(self) -> None:
        # Arrange
        path = self.repository.root / "Cargo.toml"
        contents = path.read_text(encoding="utf-8")
        path.write_text(
            contents.replace(
                'flektor-sdk = { path = "sdk/rust", version = "1.2.3" }\n',
                "",
            ),
            encoding="utf-8",
        )

        # Act
        errors = self.versions.check()

        # Assert
        self.assertTrue(
            any(
                "required selector workspace.dependencies.flektor-sdk.version" in error
                for error in errors
            )
        )

    def test_set_updates_every_manifest_and_nothing_else(self) -> None:
        # Arrange
        unrelated_path = self.repository.root / "unrelated.txt"
        unrelated_path.write_text("keep\n", encoding="utf-8")

        # Act
        changes = self.versions.set("2.0.0")

        # Assert
        self.assertEqual(len(changes), 3)
        self.assertEqual(self.versions.check(), [])
        self.assertIn('version = "2.0.0"', (self.repository.root / "Cargo.toml").read_text())
        self.assertIn('serde = { version = "1"', (self.repository.root / "Cargo.toml").read_text())
        self.assertEqual(unrelated_path.read_text(encoding="utf-8"), "keep\n")
        contract = self.repository.root / "contracts/1.0.0/contract-baseline.json"
        self.assertEqual(
            json.loads(contract.read_text(encoding="utf-8"))["contractVersion"],
            "1.0.0",
        )

    def test_set_cli_prints_the_manifest_diff(self) -> None:
        # Arrange
        script = REPOSITORY_ROOT / "scripts/internal/release_version.py"

        # Act
        result = subprocess.run(
            [sys.executable, str(script), "--set", "2.0.0", "--root", str(self.repository.root)],
            check=False,
            capture_output=True,
            text=True,
        )

        # Assert
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Cargo.toml", result.stdout)
        self.assertIn('-version = "1.2.3"', result.stdout)
        self.assertIn('+version = "2.0.0"', result.stdout)

    def test_registry_rejects_a_selector_that_the_checker_does_not_implement(self) -> None:
        # Arrange
        registry = self.repository.root / "scripts/internal/release-manifests.json"
        contents = json.loads(registry.read_text(encoding="utf-8"))
        typescript = next(item for item in contents["manifests"] if item["kind"] == "npm")
        typescript["selector"] = "release.version"
        registry.write_text(json.dumps(contents), encoding="utf-8")

        # Act
        errors = self.versions.registry_errors()

        # Assert
        self.assertTrue(
            any("release.version" in error and "npm selector" in error for error in errors)
        )

    def test_set_is_atomic_and_rolls_back_on_a_write_failure(self) -> None:
        # Arrange
        paths = [
            self.repository.root / relative_path
            for relative_path in ("Cargo.toml", "sdk/typescript/packages/sdk/package.json")
        ]
        before = {path: path.read_bytes() for path in paths}
        original_replace = os.replace
        replace_count = 0

        def fail_once(source: str | os.PathLike[str], target: str | os.PathLike[str]) -> None:
            nonlocal replace_count
            replace_count += 1
            if replace_count == 2:
                raise OSError("simulated replacement failure")
            original_replace(source, target)

        # Act
        with patch("atomic_manifest_writer.os.replace", side_effect=fail_once):
            with self.assertRaises(ReleaseVersionError):
                self.versions.set("2.0.0")

        # Assert
        self.assertGreaterEqual(replace_count, 3)
        self.assertEqual({path: path.read_bytes() for path in paths}, before)

    def test_invalid_version_modifies_no_file(self) -> None:
        # Arrange
        paths = [
            self.repository.root / relative_path
            for relative_path in ("Cargo.toml", "sdk/typescript/packages/sdk/package.json")
        ]
        before = {path: path.read_bytes() for path in paths}

        # Act
        with self.assertRaises(ReleaseVersionError):
            self.versions.set("v2.0")

        # Assert
        self.assertEqual({path: path.read_bytes() for path in paths}, before)

    def test_set_moves_the_runtime_pins_and_the_native_inventories(self) -> None:
        # Arrange
        root = self.repository.root
        package = root / "sdk/typescript/packages/sdk/package.json"
        contents = json.loads(package.read_text(encoding="utf-8"))
        contents["optionalDependencies"] = {"@flektor-io/runtime-darwin-arm64": "1.2.3"}
        package.write_text(json.dumps(contents, indent=2), encoding="utf-8")
        support = root / "sdk/metadata/inventory/native-host-support.json"
        support.parent.mkdir(parents=True, exist_ok=True)
        support.write_text(json.dumps({"sdkVersion": "1.2.3", "targets": []}), encoding="utf-8")
        catalog = root / "plugins/manager/publication-catalog.json"
        catalog.parent.mkdir(parents=True, exist_ok=True)
        catalog.write_text(json.dumps({"packages": [{"version": "1.2.3"}, {"version": "0.9.0"}]}), encoding="utf-8")

        # Act
        self.versions.set("1.2.4")

        # Assert
        pins = json.loads(package.read_text(encoding="utf-8"))["optionalDependencies"]
        versions = [entry["version"] for entry in json.loads(catalog.read_text(encoding="utf-8"))["packages"]]
        self.assertEqual(pins, {"@flektor-io/runtime-darwin-arm64": "1.2.4"})
        self.assertEqual(json.loads(support.read_text(encoding="utf-8"))["sdkVersion"], "1.2.4")
        self.assertEqual(versions, ["1.2.4", "0.9.0"])
        self.assertEqual(self.versions.check(), [])

    def test_check_reports_a_stale_runtime_pin_and_a_stale_native_inventory(self) -> None:
        # Arrange
        root = self.repository.root
        package = root / "sdk/typescript/packages/sdk/package.json"
        contents = json.loads(package.read_text(encoding="utf-8"))
        contents["optionalDependencies"] = {"@flektor-io/runtime-darwin-arm64": "1.2.2"}
        package.write_text(json.dumps(contents, indent=2), encoding="utf-8")
        support = root / "sdk/metadata/inventory/native-host-support.json"
        support.parent.mkdir(parents=True, exist_ok=True)
        support.write_text(json.dumps({"sdkVersion": "1.2.2", "targets": []}), encoding="utf-8")

        # Act
        errors = self.versions.check()

        # Assert
        self.assertEqual(len(errors), 2)
        self.assertIn("@flektor-io/runtime-darwin-arm64 uses 1.2.2; expected 1.2.3", errors[0])
        self.assertIn("sdkVersion uses 1.2.2; expected 1.2.3", errors[1])

    def test_manifest_list_covers_every_published_product_and_paths_exist(self) -> None:
        # Arrange
        versions = ReleaseVersions(REPOSITORY_ROOT)

        # Act
        errors = versions.registry_errors()

        # Assert
        self.assertEqual(errors, [])

    def test_vendored_cargo_packages_are_not_first_party_release_products(self) -> None:
        # Arrange
        manifest = self.repository.root / "vendor/polars-arrow/Cargo.toml"
        manifest.parent.mkdir(parents=True)
        manifest.write_text(
            '[package]\nname = "polars-arrow"\nversion = "0.55.2"\n',
            encoding="utf-8",
        )

        # Act
        errors = self.versions.registry_errors()

        # Assert
        self.assertEqual(errors, [])

    def test_release_version_updates_only_stable_products_and_workspace_dependencies(self) -> None:
        # Arrange
        cargo_manifest = self.repository.root / "Cargo.toml"
        plugin_manifest = self.repository.root / "plugins/api/Cargo.toml"

        # Act
        changes = self.versions.set("1.2.4")
        errors = self.versions.check()

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(sum(1 for change in changes if change.path == cargo_manifest), 1)
        self.assertEqual(
            {(change.path.relative_to(self.repository.root)).as_posix() for change in changes},
            {
                "Cargo.toml",
                "plugins/api/Cargo.toml",
                "sdk/typescript/packages/sdk/package.json",
            },
        )
        self.assertIn('version = "1.2.4"', plugin_manifest.read_text())

    def test_check_finds_a_published_manifest_that_is_not_registered(self) -> None:
        # Arrange
        unknown = self.repository.root / "extra/Cargo.toml"
        unknown.parent.mkdir(parents=True)
        unknown.write_text(
            '[package]\nname = "extra-product"\nversion = "1.2.3"\n',
            encoding="utf-8",
        )
        extra_npm = self.repository.root / "sdk/typescript/packages/extra/package.json"
        extra_npm.parent.mkdir(parents=True)
        extra_npm.write_text(
            '{"name":"@flektor-io/extra","version":"1.2.3","private":false}\n',
            encoding="utf-8",
        )

        # Act
        errors = self.versions.check()

        # Assert
        self.assertTrue(any("extra/Cargo.toml" in error for error in errors))
        self.assertTrue(any("extra/package.json" in error for error in errors))


if __name__ == "__main__":
    unittest.main()
