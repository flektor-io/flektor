from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from generate_sboms import (
    ComponentIdentity,
    Ecosystem,
    ArtifactSbom,
    LockedLicenses,
    SbomGeneratorKind,
    LockfileInventory,
    SbomDocument,
    SbomGenerator,
    SbomPlan,
    RUST_PUBLIC_PACKAGES,
)


class GenerateSbomsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.repository = self.root / "repository"
        self.artifacts = self.root / "artifacts"
        self.output = self.root / "output"
        (self.repository / "sdk/metadata/inventory").mkdir(parents=True)
        support = json.loads(
            (Path(__file__).resolve().parents[2] / "sdk/metadata/inventory/native-host-support.json").read_text(
                encoding="utf-8"
            )
        )
        (self.repository / "sdk/metadata/inventory/native-host-support.json").write_text(
            json.dumps(support), encoding="utf-8"
        )
        self.targets = tuple(item["triple"] for item in support["targets"])
        self.release_targets = tuple(
            item["triple"] for item in support["targets"] if item.get("release", True)
        )
        self.libraries = {item["triple"]: item["library"] for item in support["targets"]}
        self.profiles = tuple(support["profiles"])
        self.artifact_profile = support["artifact"]["profile"]
        self.artifact_feature_set = support["artifact"]["featureSet"]
        self.sdk_version = support["sdkVersion"]
        self.rust_versions = {
            package_name: self.sdk_version if package_name == "flektor-sdk" else "0.1.0"
            for package_name in RUST_PUBLIC_PACKAGES
        }
        for package_name, package_version in self.rust_versions.items():
            manifest = self.repository / RUST_PUBLIC_PACKAGES[package_name]
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text(
                f'[package]\nname = "{package_name}"\nversion = "{package_version}"\n',
                encoding="utf-8",
            )
        self.sbom_document = SbomDocument(self.repository)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def make_release_artifacts(self) -> None:
        for target, library in self.libraries.items():
            path = self.artifacts / "native" / f"flektor-native-host-{target}-{self.artifact_profile}.zip"
            path.parent.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr(library, b"native library")
                archive.writestr("flektor-process-host", b"process Host")
                archive.writestr("bridge-manifest.json", b"{}")
                archive.writestr("provenance.json", b"{}")
                archive.writestr("THIRD-PARTY-NOTICES.txt", b"notices")
                archive.writestr("LICENSE", b"license")
        for target in self.targets:
            extension = "zip" if target.endswith("-msvc") else "tar.gz"
            cli = self.artifacts / "cli" / f"flektorctl-{self.sdk_version}-{target}.{extension}"
            cli.parent.mkdir(parents=True, exist_ok=True)
            cli.write_bytes(b"flektorctl")
        for package_name, package_version in self.rust_versions.items():
            crate = self.artifacts / "rust" / f"{package_name}-{package_version}.crate"
            crate.parent.mkdir(parents=True, exist_ok=True)
            crate.write_bytes(b"crate")
        npm = self.artifacts / "typescript" / f"flektor-io-sdk-{self.sdk_version}.tgz"
        npm.parent.mkdir(parents=True, exist_ok=True)
        npm.write_bytes(b"SDK package")

    @staticmethod
    def document() -> dict[str, object]:
        return {
            "bomFormat": "CycloneDX",
            "specVersion": "1.5",
            "metadata": {
                "component": {
                    "type": "application",
                    "name": "flektor-sdk",
                    "version": "1.0.0",
                }
            },
            "components": [],
        }

    def test_plan_lists_all_release_artifacts_and_native_coverage(self) -> None:
        # Arrange
        self.make_release_artifacts()

        # Act
        plan = SbomPlan.for_release(self.repository, self.artifacts, self.output)

        # Assert
        self.assertEqual(
            len(plan.artifacts),
            len(self.release_targets)
            + len(self.release_targets)
            + len(RUST_PUBLIC_PACKAGES)
            + 1,
        )
        rust_artifact = next(
            item for item in plan.artifacts if item.identifier == "rust-flektor-sdk"
        )
        self.assertEqual(
            rust_artifact.cargo_manifest,
            self.repository / RUST_PUBLIC_PACKAGES["flektor-sdk"],
        )
        native_artifact = next(
            item for item in plan.artifacts if item.identifier.startswith("native-")
        )
        self.assertEqual(
            native_artifact.additional_cargo_manifests,
            (self.repository / "apps/process-launcher/Cargo.toml",),
        )
        rust_artifacts = {
            item.identifier: item
            for item in plan.artifacts
            if item.identifier.startswith("rust-")
        }
        self.assertEqual(
            set(rust_artifacts),
            {f"rust-{name}" for name in RUST_PUBLIC_PACKAGES},
        )
        for package_name, package_version in self.rust_versions.items():
            artifact = rust_artifacts[f"rust-{package_name}"]
            self.assertEqual(artifact.artifact.name, f"{package_name}-{package_version}.crate")
            self.assertEqual(
                artifact.cargo_manifest,
                self.repository / RUST_PUBLIC_PACKAGES[package_name],
            )
        npm_artifacts = {
            item.identifier: item.native_targets
            for item in plan.artifacts
            if item.identifier == "npm-sdk"
        }
        self.assertEqual(set(npm_artifacts), {"npm-sdk"})
        for targets in npm_artifacts.values():
            self.assertEqual(targets, ())
        platform_artifacts = [
            item for item in plan.artifacts if item.identifier.startswith("npm-runtime-")
        ]
        self.assertEqual(platform_artifacts, [])
        self.assertEqual(
            {(item["triple"], item["profile"]) for item in plan.native_assets},
            {(target, profile) for target in self.release_targets for profile in self.profiles},
        )
        native_artifacts = [item for item in plan.artifacts if item.identifier.startswith("native-")]
        self.assertEqual(len(native_artifacts), len(self.release_targets))
        self.assertTrue(all(item.cargo_features == (self.artifact_feature_set,) for item in native_artifacts))
        cli_artifacts = [item for item in plan.artifacts if item.identifier.startswith("cli-")]
        self.assertEqual(len(cli_artifacts), len(self.release_targets))

    def test_native_sbom_merges_the_launcher_dependency_bom(self) -> None:
        # Arrange
        artifact = ArtifactSbom(
            identifier="native-test-universal",
            artifact=self.artifacts / "native" / "test.zip",
            ecosystem=Ecosystem.RUST,
            generator=SbomGeneratorKind.CARGO_CYCLONEDX,
            output=self.repository / "output" / "native-test.cdx.json",
            cargo_manifest=self.repository / "apps/loopback/Cargo.toml",
            additional_cargo_manifests=(self.repository / "apps/process-launcher/Cargo.toml",),
            native_binary=True,
            include_lockfiles=False,
        )
        primary_bom = self.output / "loopback.cdx.json"
        launcher_bom = self.output / "launcher.cdx.json"
        native_bom = self.output / "native.cdx.json"
        artifact.output.parent.mkdir(parents=True, exist_ok=True)
        plan = SbomPlan(
            repository_root=self.repository,
            artifact_root=self.artifacts,
            output_root=self.output,
            sdk_version=self.sdk_version,
            native_assets=(),
            artifacts=(artifact,),
        )
        merged_inputs: list[Path] = []
        generator = SbomGenerator(self.repository)

        def write_merged(inputs: list[Path], _: object, __: object) -> None:
            merged_inputs.extend(inputs)
            artifact.output.write_text(json.dumps(self.document()), encoding="utf-8")

        with patch.object(SbomGenerator, "_cargo_bom", side_effect=[primary_bom, launcher_bom]), patch.object(
            SbomGenerator, "_native_bom", return_value=native_bom
        ), patch.object(SbomGenerator, "_merge", side_effect=write_merged), patch.object(
            SbomGenerator, "_validate"
        ):
            # Act
            generator.run(plan)

        # Assert
        self.assertEqual(merged_inputs, [native_bom, launcher_bom])

    def test_dry_run_plan_contains_only_current_release_products(self) -> None:
        # Arrange
        plan = SbomPlan.for_release(self.repository, self.artifacts, self.output, allow_missing=True)

        # Act
        ecosystems = {item.ecosystem for item in plan.artifacts}

        # Assert
        self.assertEqual(
            len(plan.artifacts),
            len(self.release_targets)
            + len(self.release_targets)
            + len(RUST_PUBLIC_PACKAGES)
            + 1,
        )
        self.assertEqual(ecosystems, {Ecosystem.RUST, Ecosystem.TYPESCRIPT})

    def test_missing_locked_component_is_reported(self) -> None:
        # Arrange
        (self.repository / "Cargo.lock").write_text(
            '[[package]]\nname = "alpha"\nversion = "1.0.0"\nsource = "registry+https://example.test"\n',
            encoding="utf-8",
        )
        document = self.document()

        # Act
        missing = LockfileInventory(self.repository).missing(Ecosystem.RUST, document)

        # Assert
        self.assertEqual(missing, [ComponentIdentity("alpha", "1.0.0")])

    def test_bun_inventory_follows_only_the_published_sdk_dependencies(self) -> None:
        # Arrange
        bun_lock = self.repository / "sdk/typescript/bun.lock"
        bun_lock.parent.mkdir(parents=True, exist_ok=True)
        bun_lock.write_text(
            '{"workspaces":{"packages/sdk":{"dependencies":{"@scope/lib":"^1"},'
            '"optionalDependencies":{"@flektor-io/runtime":"0.1.0"},"devDependencies":{"tool":"^9"},},},'
            '"packages":{"@scope/lib":["@scope/lib@1.2.3","",{"dependencies":{"alpha":"^2"},"optionalDependencies":{"native":"1.0.0"}},"hash"],'
            '"native":["native@1.0.0","",{"os":"linux","cpu":"none"},"hash"],'
            '"@scope/lib/alpha":["alpha@2.0.0","",{},"hash"],"alpha":["alpha@1.0.0","",{},"hash"],'
            '"@flektor-io/runtime":["@flektor-io/runtime@workspace:packages/runtime"],'
            '"tool":["tool@9.0.0","",{},"hash"],},}',
            encoding="utf-8",
        )

        # Act
        inventory = LockfileInventory(self.repository).expected(Ecosystem.TYPESCRIPT)

        # Assert
        self.assertEqual(
            inventory,
            {ComponentIdentity("@scope/lib", "1.2.3"), ComponentIdentity("alpha", "2.0.0")},
        )

    def test_lockfile_components_have_the_license_of_their_package(self) -> None:
        # Arrange
        (self.repository / "Cargo.lock").write_text(
            '[[package]]\nname = "alpha"\nversion = "1.0.0"\nsource = "registry+https://example.test"\n',
            encoding="utf-8",
        )
        inventory = LockfileInventory(self.repository)
        metadata = json.dumps(
            {"packages": [{"name": "alpha", "version": "1.0.0", "license": "MIT/Apache-2.0"}]}
        )

        # Act
        with patch(
            "generate_sboms.subprocess.run",
            return_value=subprocess.CompletedProcess([], 0, stdout=metadata),
        ):
            bom = SbomGenerator(self.repository)._lockfile_bom(Ecosystem.RUST, inventory, self.output)
        document = json.loads(bom.read_text(encoding="utf-8"))

        # Assert
        self.assertEqual(inventory.missing(Ecosystem.RUST, document), [])
        self.assertEqual(document["components"][0]["licenses"], [{"expression": "MIT OR Apache-2.0"}])
        self.assertEqual(
            document["metadata"]["component"]["name"],
            "rust dependency lock inventory",
        )

    def test_syft_bom_retains_subject_component_for_hierarchical_merge(self) -> None:
        # Arrange
        source = self.repository / "sdk.tar.gz"
        source.touch()

        def write_syft_document(command: list[str], **_: object) -> None:
            destination = Path(command[-1].split("=", 1)[1])
            destination.write_text(json.dumps(self.document()), encoding="utf-8")

        generator = SbomGenerator(self.repository)

        # Act
        with patch("generate_sboms.subprocess.run", side_effect=write_syft_document):
            result = generator._syft_bom(source, "sdk-package", self.output, "0.1.0")
        document = json.loads(result.read_text(encoding="utf-8"))

        # Assert
        self.assertEqual(document["metadata"]["component"]["name"], "flektor-sdk")

    def test_prepare_fills_component_metadata_and_removes_absolute_paths(self) -> None:
        # Arrange
        document = self.document()
        document["components"] = [
            {
                "type": "library",
                "name": "alpha",
                "version": "1.2.3",
                "purl": "pkg:cargo/alpha@1.2.3",
                "description": f"built from {self.repository}/Cargo.toml",
                "properties": [
                    {"name": "source", "value": "/home/runner/work/flektor/Cargo.toml"},
                    {"name": "file-source", "value": "input file:///opt/hostedtoolcache/Cargo.toml"},
                ],
                "components": [{"purl": "pkg:cargo/beta@2.0.0"}],
            }
        ]

        # Act
        prepared = self.sbom_document.prepare(document)

        # Assert
        encoded = json.dumps(prepared)
        self.assertNotIn(str(self.repository), encoded)
        self.assertNotIn("/home/runner", encoded)
        self.assertNotIn("/opt/hostedtoolcache", encoded)
        self.assertEqual(prepared["components"][0]["licenses"][0]["license"]["name"], "NOASSERTION")
        nested = prepared["components"][0]["components"][0]
        self.assertEqual(nested["name"], "beta")
        self.assertEqual(nested["version"], "NOASSERTION")
        self.assertTrue(nested["licenses"])

    def test_prepare_keeps_the_references_of_local_packages_unique(self) -> None:
        # Arrange
        document = self.document()
        document["dependencies"] = [
            {
                "ref": "root",
                "dependsOn": [f"path+file://{self.repository}/{name}#0.1.0" for name in ("engine/core", "hosting")],
            }
        ]

        # Act
        prepared = self.sbom_document.prepare(document)

        # Assert
        self.assertEqual(
            prepared["dependencies"][0]["dependsOn"], ["path+engine/core#0.1.0", "path+hosting#0.1.0"]
        )

    def test_typescript_licenses_come_from_the_installed_packages(self) -> None:
        # Arrange
        manifest = self.repository / "sdk/typescript/node_modules/alpha/package.json"
        manifest.parent.mkdir(parents=True)
        manifest.write_text('{"name":"alpha","version":"1.0.0","license":"MIT"}', encoding="utf-8")

        # Act
        licenses = LockedLicenses(self.repository).read(Ecosystem.TYPESCRIPT)

        # Assert
        self.assertEqual(licenses, {ComponentIdentity("alpha", "1.0.0"): "MIT"})

    def test_the_windows_executable_is_described_as_our_own_component(self) -> None:
        # Arrange
        document = {
            "components": [
                {"type": "application", "name": "flektorctl", "version": "UNKNOWN"},
                {"type": "file", "name": "/tmp/syft-archive-contents-1/flektorctl.exe"},
                {"type": "application", "name": "other", "version": "UNKNOWN"},
            ]
        }

        # Act
        SbomGenerator._describe_cli_executable(document, "0.1.0")

        # Assert
        package, executable, other = document["components"]
        self.assertEqual((package["name"], package["version"]), ("flektorctl", "0.1.0"))
        self.assertEqual((executable["name"], executable["version"]), ("flektorctl.exe", "0.1.0"))
        self.assertEqual(package["licenses"], [{"license": {"id": "MIT"}}])
        self.assertEqual(executable["licenses"], package["licenses"])
        self.assertEqual(other, {"type": "application", "name": "other", "version": "UNKNOWN"})

    def test_merge_does_not_pass_a_scoped_name_as_a_response_file(self) -> None:
        # Arrange
        self.make_release_artifacts()
        plan = SbomPlan.for_release(self.repository, self.artifacts, self.repository / "output")
        artifact = next(item for item in plan.artifacts if item.identifier == "npm-sdk")

        # Act
        with patch("generate_sboms.subprocess.run") as run:
            SbomGenerator(self.repository)._merge([self.repository / "input.cdx.json"], artifact, plan)

        # Assert
        command = run.call_args.args[0]
        self.assertFalse([argument for argument in command if argument.startswith("@")])

    def test_the_container_writes_as_the_current_user_with_the_pinned_image(self) -> None:
        # Arrange
        installer = Path(__file__).resolve().parents[1] / "internal" / "install_release_tools.sh"

        # Act
        with patch("generate_sboms.shutil.which", return_value=None):
            command = SbomGenerator(self.repository)._cyclonedx_prefix(self.repository)

        # Assert
        self.assertEqual(command[command.index("--user") + 1], f"{os.getuid()}:{os.getgid()}")
        self.assertIn(f"docker pull '{command[-1]}'", installer.read_text(encoding="utf-8"))

    def test_prepare_rejects_credential_like_values(self) -> None:
        # Arrange
        document = self.document()
        document["metadata"]["component"]["description"] = "Bearer abcdefghijklmnopqrstuvwxyz123456"

        # Act
        with self.assertRaisesRegex(ValueError, "credential-like"):
            self.sbom_document.prepare(document)

        # Assert
        self.assertEqual(document["metadata"]["component"]["name"], "flektor-sdk")

    def test_prepare_rejects_non_cyclonedx_documents(self) -> None:
        # Arrange
        document = self.document()
        document["bomFormat"] = "SPDX"

        # Act
        with self.assertRaisesRegex(ValueError, "not a CycloneDX"):
            self.sbom_document.prepare(document)

        # Assert
        self.assertEqual(document["bomFormat"], "SPDX")

    def test_prepare_rejects_unsupported_cyclonedx_schema_versions(self) -> None:
        # Arrange
        document = self.document()
        document["specVersion"] = "1.4"

        # Act
        with self.assertRaisesRegex(ValueError, "CycloneDX 1.5"):
            self.sbom_document.prepare(document)

        # Assert
        self.assertEqual(document["specVersion"], "1.4")


if __name__ == "__main__":
    unittest.main()
