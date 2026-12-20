#!/usr/bin/env python3
import importlib.util
import io
import json
import sys
import tarfile
import tempfile
import tomllib
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "fuzz"))
from seed_corpus import ZstdRawFrame

SCRIPT = ROOT / "scripts/internal/publish_plugin_packages.py"
WORKFLOW = ROOT / ".github/workflows/release.yml"
SPEC = importlib.util.spec_from_file_location("publish_plugin_packages", SCRIPT)
assert SPEC is not None
assert SPEC.loader is not None
publish_plugin_packages = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(publish_plugin_packages)


class PublishPluginPackagesTests(unittest.TestCase):
    repository = "https://github.com/flektor-io/flektor"
    builder = "flektor-plugin-publication/2"
    permissions = {
        "network": ["host-mediated:network.egress"],
        "filesystemRead": [],
        "filesystemWrite": [],
        "environment": [],
        "subprocess": False,
        "secrets": [],
    }
    adapter_descriptor = {
        "ports": ["executionStore", "stateStore"],
        "authorities": ["ExecutionAuthority"],
        "atomicGroups": [["executionStore", "stateStore"]],
        "contractVersion": 1,
        "schemaVersion": 1,
        "capabilities": ["executionStore.atomic_commit.v1"],
        "limits": {"maxBatchItems": 100},
        "dependencies": ["flektor-postgres-catalog"],
    }
    environment_requirements = {
        "services": [],
        "supportedOperatingSystems": ["linux", "macos", "windows"],
    }

    @classmethod
    def catalog(cls, *, variants=None, dependencies=None):
        if variants is None:
            variants = [
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu"],
                }
            ]
        return {
            "schema": "flektor.plugin-publication/v2",
            "builder": cls.builder,
            "repository": cls.repository,
            "engineCompatibility": "^1.0.0",
            "protocolCompatibility": "^1",
            "contractCompatibility": "^1.0.0",
            "abiCompatibility": "^1.0.0",
            "targets": [
                {
                    "triple": "x86_64-unknown-linux-gnu",
                    "runner": "ubuntu-24.04",
                    "executableSuffix": "",
                },
                {
                    "triple": "aarch64-apple-darwin",
                    "runner": "macos-15",
                    "executableSuffix": "",
                },
                {
                    "triple": "wasm-portable",
                    "runner": "ubuntu-24.04",
                    "executableSuffix": "",
                },
            ],
            "packages": [
                {
                    "packageId": "flektor-test-provider",
                    "namespace": "flektor.test",
                    "version": "1.0.0",
                    "type": "connector",
                    "license": "MIT",
                    "cargoPackage": "flektor-test-provider",
                    "binaryName": "flektor-test-sidecar",
                    "requiredPermissions": ["network.egress"],
                    "permissions": cls.permissions,
                    "dependencies": dependencies or [],
                    "operators": ["FLEKTOR.TEST:RUN"],
                    "environmentRequirements": cls.environment_requirements,
                    "variants": variants,
                }
            ],
        }

    @classmethod
    def package_archive(cls, entry: dict, variant: dict, source_revision: str) -> bytes:
        executable = variant["executablePath"]
        binary = b"test executable bytes"
        files = {
            executable: binary,
            "LICENSE": (ROOT / "LICENSE").read_bytes(),
            "THIRD-PARTY-NOTICES.txt": (ROOT / "THIRD-PARTY-NOTICES.txt").read_bytes(),
        }
        operators = [{"kind": kind, "schemaVersion": 1} for kind in entry["operators"]]
        manifest = {
            "schema": "flektor.plugin-package/v1",
            "packageId": entry["packageId"],
            "version": entry["version"],
            "targetTriple": variant["targetTriple"] or "",
            "lane": variant["lane"],
            "executionProfile": variant["profile"],
            "executable": executable,
            "engineCompatibility": "^1.0.0",
            "protocolCompatibility": "^1",
            "permissions": entry["permissions"],
            "capabilities": ["network"],
            "operators": operators,
            "environmentRequirements": entry["environmentRequirements"],
            "files": {
                path: f"sha256:{publish_plugin_packages.hashlib.sha256(content).hexdigest()}"
                for path, content in files.items()
            },
            "provenance": {
                "sourceRevision": source_revision,
                "repository": cls.repository,
                "builder": cls.builder,
            },
        }
        manifest_bytes = publish_plugin_packages.canonical_json(manifest)
        tar_bytes = io.BytesIO()
        with tarfile.open(fileobj=tar_bytes, mode="w", format=tarfile.USTAR_FORMAT) as package:
            manifest_info = tarfile.TarInfo("manifest.json")
            manifest_info.size = len(manifest_bytes)
            manifest_info.mode = 0o644
            manifest_info.mtime = 0
            package.addfile(manifest_info, io.BytesIO(manifest_bytes))
            for path, content in sorted(files.items()):
                file_info = tarfile.TarInfo(path)
                file_info.size = len(content)
                file_info.mode = 0o755 if path == executable else 0o644
                file_info.mtime = 0
                package.addfile(file_info, io.BytesIO(content))
        return ZstdRawFrame.encode(tar_bytes.getvalue())

    @classmethod
    def write_archives(cls, catalog: dict, archives: Path, source_revision: str) -> None:
        archives.mkdir(parents=True, exist_ok=True)
        entry = catalog["packages"][0]
        for variant in publish_plugin_packages.expanded_variants(catalog, entry):
            name = f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
            (archives / name).write_bytes(cls.package_archive(entry, variant, source_revision))

    def test_official_catalog_omits_the_component_runner_and_uses_native_sidecars(self) -> None:
        # Arrange
        catalog = publish_plugin_packages.load_catalog(
            ROOT / "plugins/manager/publication-catalog.json"
        )

        # Act
        publish_plugin_packages.validate_catalog(catalog)

        # Assert
        packages = {entry["packageId"]: entry for entry in catalog["packages"]}
        inventory = json.loads(
            (ROOT / "contracts/1.0.0/first-party-connector-catalog.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(
            set(packages),
            {connector["packageId"] for connector in inventory["connectors"]},
        )
        publish_plugin_packages.validate_catalog(
            catalog,
            expected_package_ids={connector["packageId"] for connector in inventory["connectors"]},
        )
        self.assertEqual(len(catalog["targets"]), 6)
        self.assertNotIn("flektor.component-runner", packages)
        self.assertEqual(len(packages), 15)
        self.assertEqual(
            sum(len(variant["targets"]) for entry in packages.values() for variant in entry["variants"]),
            87,
        )
        self.assertEqual(packages["flektor-shell"]["variants"][0]["targets"], [
            "x86_64-unknown-linux-gnu",
            "aarch64-unknown-linux-gnu",
            "x86_64-unknown-linux-musl",
            "aarch64-unknown-linux-musl",
        ])
        self.assertEqual(packages["flektor-docker"]["variants"][0]["targets"], [
            "aarch64-apple-darwin",
            "x86_64-unknown-linux-gnu",
            "aarch64-unknown-linux-gnu",
            "x86_64-unknown-linux-musl",
            "aarch64-unknown-linux-musl",
        ])
        self.assertEqual(packages["flektor-cache"]["buildFeatures"], ["cache-redis"])
        self.assertEqual(
            packages["flektor-messaging"]["buildFeatures"],
            ["messaging-kafka", "messaging-amqp", "messaging-sqs"],
        )
        self.assertTrue(
            all(variant["lane"] == "native" for entry in packages.values() for variant in entry["variants"])
        )

    def test_official_catalog_versions_match_provider_cargo_metadata(self) -> None:
        # Arrange
        catalog = publish_plugin_packages.load_catalog(
            ROOT / "plugins/manager/publication-catalog.json"
        )
        workspace = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
        self.assertEqual(workspace["workspace"]["package"]["version"], "0.1.0")

        # Act
        publish_plugin_packages.validate_provider_package_versions(catalog)

        # Assert
        catalog["packages"][0]["version"] = "1.0.0"
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "catalog version does not match provider Cargo package version",
        ):
            publish_plugin_packages.validate_provider_package_versions(catalog)

    def test_default_asset_base_url_uses_the_selected_github_release(self) -> None:
        catalog = self.catalog()
        self.assertEqual(
            publish_plugin_packages.default_asset_base_url(catalog, "v0.1.0"),
            "https://github.com/flektor-io/flektor/releases/download/v0.1.0",
        )

    def test_official_catalog_rejects_an_omitted_connector(self) -> None:
        # Arrange
        catalog = publish_plugin_packages.load_catalog(
            ROOT / "plugins/manager/publication-catalog.json"
        )
        expected = {entry["packageId"] for entry in catalog["packages"]}
        expected.add("flektor-omitted")

        # Act / Assert
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "official first-party connector inventory: missing flektor-omitted",
        ):
            publish_plugin_packages.validate_catalog(catalog, expected_package_ids=expected)

    def test_environment_requirements_are_required_and_validated(self) -> None:
        # Arrange
        catalog = self.catalog()
        catalog["packages"][0]["environmentRequirements"] = {
            "services": [{"name": "redis", "minimumVersion": "7.4"}],
            "supportedOperatingSystems": ["linux", "macos", "windows"],
        }

        # Act
        publish_plugin_packages.validate_catalog(catalog)
        catalog["packages"][0]["environmentRequirements"]["supportedOperatingSystems"] = []

        # Assert
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "supported operating systems are invalid",
        ):
            publish_plugin_packages.validate_catalog(catalog)

    def test_external_service_requires_a_minimum_version(self) -> None:
        # Arrange
        requirements = {
            "services": [{"name": "redis"}],
            "supportedOperatingSystems": ["linux"],
        }

        # Act
        error = None
        try:
            publish_plugin_packages.validate_environment_requirements(
                "flektor-cache", requirements
            )
        except publish_plugin_packages.PublicationError as caught:
            error = caught

        # Assert
        self.assertRegex(str(error), "environment service declaration is invalid")

    def test_runner_archive_does_not_require_connector_metadata_or_operators(self) -> None:
        # Arrange
        catalog = self.catalog()
        entry = catalog["packages"][0]
        entry.update(
            {
                "packageId": "flektor.component-runner",
                "namespace": "flektor.component_runner",
                "type": "runner",
                "cargoPackage": "flektor-app-component-runner",
                "binaryName": "flektor-app-component-runner",
                "requiredPermissions": [],
                "permissions": {
                    "network": [],
                    "filesystemRead": [],
                    "filesystemWrite": [],
                    "environment": [],
                    "subprocess": False,
                    "secrets": [],
                },
                "operators": [],
            }
        )
        variant = publish_plugin_packages.expanded_variants(catalog, entry)[0]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            build = root / "builds" / entry["packageId"] / variant["targetName"]
            build.mkdir(parents=True)
            (build / "binary").write_bytes(b"verified component runner")

            # Act
            created = publish_plugin_packages.create_archives(
                catalog,
                root / "builds",
                root / "archives",
                source_revision="deadbeef",
            )
            manifest, _, _ = publish_plugin_packages.package_manifest(created[0])

        # Assert
        self.assertEqual(manifest["packageId"], "flektor.component-runner")
        self.assertEqual(manifest["operators"], [])
        self.assertEqual(manifest["capabilities"], [])

    def test_index_contains_every_target_variant_and_full_metadata(self) -> None:
        # Arrange
        catalog = self.catalog(
            variants=[
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu", "aarch64-apple-darwin"],
                }
            ]
        )
        with tempfile.TemporaryDirectory() as temporary:
            archives = Path(temporary) / "archives"
            self.write_archives(catalog, archives, "deadbeef")

            # Act
            index = publish_plugin_packages.build_index(
                catalog,
                release="v1.0.0",
                source_revision="deadbeef",
                archives_dir=archives,
                base_url="https://downloads.example.invalid/release",
                generated_at=publish_plugin_packages.datetime(
                    2026, 1, 1, tzinfo=publish_plugin_packages.timezone.utc
                ),
                sequence=4,
            )

            # Assert
            package = index["packages"][0]
            self.assertEqual(index["registry"], "official")
            self.assertEqual(index["sequence"], 4)
            self.assertEqual(len(package["artifacts"]), 2)
            self.assertEqual(
                {item["targetTriple"] for item in package["artifacts"]},
                {"x86_64-unknown-linux-gnu", "aarch64-apple-darwin"},
            )
            self.assertEqual(package["metadata"]["packageType"], "connector")
            self.assertEqual(package["metadata"]["license"], "MIT")
            self.assertEqual(package["metadata"]["provenance"]["sourceRevision"], "deadbeef")
            artifact = package["artifacts"][0]
            self.assertEqual(artifact["profile"], "trusted-native")
            self.assertEqual(artifact["mode"], "sidecar")
            self.assertEqual(artifact["executablePath"], "bin/flektor-test-sidecar")
            self.assertTrue(artifact["executableSha256"].startswith("sha256:"))
            self.assertEqual(artifact["permissions"], self.permissions)

    def test_adapter_index_signs_a_normalized_service_descriptor(self) -> None:
        # Arrange
        catalog = self.catalog()
        package = catalog["packages"][0]
        package["type"] = "adapter"
        package["operators"] = []
        package["adapterDescriptor"] = {
            **self.adapter_descriptor,
            "ports": ["stateStore", "executionStore"],
            "authorities": ["ExecutionAuthority"],
            "atomicGroups": [["stateStore", "executionStore"]],
        }
        with tempfile.TemporaryDirectory() as temporary:
            archives = Path(temporary) / "archives"
            self.write_archives(catalog, archives, "deadbeef")

            # Act
            index = publish_plugin_packages.build_index(
                catalog,
                release="v1.0.0",
                source_revision="deadbeef",
                archives_dir=archives,
                base_url="https://downloads.example.invalid/release",
                generated_at=publish_plugin_packages.datetime(
                    2026, 1, 1, tzinfo=publish_plugin_packages.timezone.utc
                ),
            )

        # Assert
        metadata = index["packages"][0]["metadata"]
        self.assertEqual(metadata["packageType"], "adapter")
        self.assertEqual(metadata["adapterDescriptor"], self.adapter_descriptor)

    def test_adapter_publication_requires_a_valid_descriptor(self) -> None:
        # Arrange
        catalog = self.catalog()
        catalog["packages"][0]["type"] = "adapter"
        catalog["packages"][0]["operators"] = []

        # Act
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "adapter descriptor is invalid",
        ):
            publish_plugin_packages.validate_catalog(catalog)

    def test_non_adapter_publication_rejects_an_adapter_descriptor(self) -> None:
        # Arrange
        catalog = self.catalog()
        catalog["packages"][0]["adapterDescriptor"] = self.adapter_descriptor

        # Act
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "only adapter packages can declare",
        ):
            publish_plugin_packages.validate_catalog(catalog)

    def test_adapter_publication_rejects_atomic_groups_outside_declared_ports(self) -> None:
        # Arrange
        catalog = self.catalog()
        package = catalog["packages"][0]
        package["type"] = "adapter"
        package["operators"] = []
        package["adapterDescriptor"] = {
            **self.adapter_descriptor,
            "atomicGroups": [["executionStore", "jobQueue"]],
        }

        # Act
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "atomic groups are invalid",
        ):
            publish_plugin_packages.validate_catalog(catalog)
            self.assertEqual(artifact["capabilities"], ["network"])

    def test_index_accepts_a_portable_wasm_variant(self) -> None:
        # Arrange
        catalog = self.catalog(
            variants=[
                {
                    "lane": "wasm",
                    "profile": "isolated",
                    "mode": "wasm_component",
                    "targets": ["wasm-portable"],
                }
            ]
        )
        with tempfile.TemporaryDirectory() as temporary:
            archives = Path(temporary) / "archives"
            self.write_archives(catalog, archives, "deadbeef")

            # Act
            index = publish_plugin_packages.build_index(
                catalog,
                release="v1.0.0",
                source_revision="deadbeef",
                archives_dir=archives,
                base_url="https://downloads.example.invalid/release",
                generated_at=publish_plugin_packages.datetime(
                    2026, 1, 1, tzinfo=publish_plugin_packages.timezone.utc
                ),
            )

            # Assert
            artifact = index["packages"][0]["artifacts"][0]
            self.assertEqual(artifact["lane"], "wasm")
            self.assertEqual(artifact["mode"], "wasm_component")
            self.assertEqual(artifact["targetTriple"], None)
            self.assertEqual(artifact["executablePath"], "component.wasm")

    def test_provider_build_becomes_a_verified_package_with_license_files(self) -> None:
        # Arrange
        catalog = self.catalog()
        entry = catalog["packages"][0]
        variant = publish_plugin_packages.expanded_variants(catalog, entry)[0]
        operators = [{"kind": kind, "schemaVersion": 1} for kind in entry["operators"]]
        metadata = {
            "manifest": {
                "identity": {
                    "packageId": entry["packageId"],
                    "packageVersion": entry["version"],
                },
                "namespace": entry["namespace"],
                "permissions": entry["requiredPermissions"],
                "operatorDescriptorsDigest": publish_plugin_packages.descriptor_digest(operators),
                "capabilities": ["network"],
            },
            "operators": operators,
        }
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builds = root / "builds"
            build = builds / entry["packageId"] / variant["targetName"]
            build.mkdir(parents=True)
            (build / "binary").write_bytes(b"verified native provider")
            (build / "package-metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
            archives = root / "archives"

            # Act
            created = publish_plugin_packages.create_archives(
                catalog,
                builds,
                archives,
                source_revision="deadbeef",
            )
            index = publish_plugin_packages.build_index(
                catalog,
                release="v1.0.0",
                source_revision="deadbeef",
                archives_dir=archives,
                base_url="https://downloads.example.invalid/release",
                generated_at=publish_plugin_packages.datetime(
                    2026, 1, 1, tzinfo=publish_plugin_packages.timezone.utc
                ),
            )

            # Assert
            self.assertEqual(len(created), 1)
            self.assertEqual(index["packages"][0]["metadata"]["license"], "MIT")
            manifest, _, file_digests = publish_plugin_packages.package_manifest(created[0])
            self.assertIn("LICENSE", file_digests)
            self.assertIn("THIRD-PARTY-NOTICES.txt", file_digests)
            self.assertEqual(
                manifest["environmentRequirements"], entry["environmentRequirements"]
            )
            self.assertEqual(set(manifest["files"]), set(file_digests))

    def test_sidecar_package_version_mismatch_is_rejected(self) -> None:
        # Arrange
        entry = self.catalog()["packages"][0]
        metadata = {
            "manifest": {
                "identity": {
                    "packageId": entry["packageId"],
                    "packageVersion": "0.1.0",
                },
                "namespace": entry["namespace"],
                "permissions": entry["requiredPermissions"],
            },
            "operators": [],
        }
        with tempfile.TemporaryDirectory() as temporary:
            metadata_path = Path(temporary) / "package-metadata.json"
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

            # Act / Assert
            with self.assertRaisesRegex(
                publish_plugin_packages.PublicationError,
                "sidecar package identity does not match the catalog",
            ):
                publish_plugin_packages.sidecar_package_metadata(metadata_path, entry)

    def test_missing_archive_fails_the_complete_index_build(self) -> None:
        # Arrange
        catalog = self.catalog(
            variants=[
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu", "aarch64-apple-darwin"],
                }
            ]
        )
        with tempfile.TemporaryDirectory() as temporary:
            archives = Path(temporary) / "archives"
            archives.mkdir()
            entry = catalog["packages"][0]
            variant = publish_plugin_packages.expanded_variants(catalog, entry)[0]
            name = f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
            (archives / name).write_bytes(self.package_archive(entry, variant, "deadbeef"))

            # Act
            with self.assertRaisesRegex(publish_plugin_packages.PublicationError, "required package asset is missing"):
                publish_plugin_packages.build_index(
                    catalog,
                    release="v1.0.0",
                    source_revision="deadbeef",
                    archives_dir=archives,
                    base_url="https://downloads.example.invalid/release",
                    generated_at=publish_plugin_packages.datetime(
                        2026, 1, 1, tzinfo=publish_plugin_packages.timezone.utc
                    ),
                )

    def test_incomplete_dependency_is_rejected_before_publication(self) -> None:
        # Arrange
        catalog = self.catalog(
            dependencies=[{"packageId": "missing-runtime", "versionCompatibility": "^1.0.0"}]
        )

        # Act
        with self.assertRaisesRegex(publish_plugin_packages.PublicationError, "dependency is absent"):
            publish_plugin_packages.validate_catalog(catalog)

    def test_duplicate_and_overlapping_variants_are_rejected(self) -> None:
        # Arrange
        duplicate = self.catalog(
            variants=[
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu"],
                },
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu"],
                },
            ]
        )
        overlapping = self.catalog(
            variants=[
                {
                    "lane": "native",
                    "profile": "trusted-native",
                    "mode": "sidecar",
                    "targets": ["x86_64-unknown-linux-gnu"],
                },
                {
                    "lane": "wasm",
                    "profile": "isolated",
                    "mode": "wasm_component",
                    "targets": ["wasm-portable"],
                },
            ]
        )

        # Act
        with self.assertRaises(publish_plugin_packages.PublicationError) as duplicate_error:
            publish_plugin_packages.validate_catalog(duplicate)
        with self.assertRaises(publish_plugin_packages.PublicationError) as overlapping_error:
            publish_plugin_packages.validate_catalog(overlapping)

        # Assert
        self.assertIn("duplicate artifact variant", str(duplicate_error.exception))
        self.assertIn("overlap compatible targets", str(overlapping_error.exception))

    def test_publisher_increments_previous_sequence_and_preserves_root_state(self) -> None:
        # Arrange
        catalog = self.catalog()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archives = root / "archives"
            output = root / "output"
            previous = root / "previous-index.json"
            self.write_archives(catalog, archives, "deadbeef")
            previous.write_text(
                json.dumps(
                    {
                        "schema": "flektor.plugin-index/v1",
                        "registry": "official",
                        "sequence": 7,
                        "revokedRoots": ["revoked"],
                        "nextRoots": ["rotation"],
                    }
                ),
                encoding="utf-8",
            )

            # Act
            result = publish_plugin_packages.main(
                [
                    "--catalog",
                    str(self.write_catalog(root, catalog)),
                    "--output",
                    str(output),
                    "--archives-dir",
                    str(archives),
                    "--previous-index",
                    str(previous),
                    "--source-revision",
                    "deadbeef",
                    "--revoke-root",
                    "compromised",
                    "--next-root",
                    "replacement",
                    "--base-url",
                    "https://downloads.example.invalid/release",
                ]
            )
            index = json.loads((output / "index.json").read_text(encoding="utf-8"))

            # Assert
            self.assertEqual(result, 0)
            self.assertEqual(index["registry"], "official")
            self.assertEqual(index["sequence"], 8)
            self.assertEqual(index["revokedRoots"], ["revoked", "compromised"])
            self.assertEqual(index["nextRoots"], ["rotation", "replacement"])

    def test_release_rejects_a_nonofficial_signed_registry_identity(self) -> None:
        with self.assertRaisesRegex(
            publish_plugin_packages.PublicationError,
            "release index registry identity must be official",
        ):
            publish_plugin_packages.main(
                ["--check", "--for-release", "--registry", "first-party"]
            )

    def test_workflow_checks_the_official_signed_registry_identity(self) -> None:
        workflow = WORKFLOW.read_text(encoding="utf-8")

        self.assertIn('index.get("registry") != "official"', workflow)

    @staticmethod
    def write_catalog(root: Path, catalog: dict) -> Path:
        path = root / "catalog.json"
        path.write_text(json.dumps(catalog), encoding="utf-8")
        return path

    def test_descriptor_digest_matches_the_shared_cross_language_vectors(self) -> None:
        # Arrange
        fixture = json.loads(
            (ROOT / "contracts/1.0.0/fixtures/plugin-protocol.json").read_text(encoding="utf-8")
        )

        # Act
        actual = [
            publish_plugin_packages.descriptor_digest(vector["descriptors"])
            for vector in fixture["descriptorDigestVectors"]
        ]

        # Assert
        self.assertEqual(actual, [vector["sha256"] for vector in fixture["descriptorDigestVectors"]])

    def test_release_guard_rejects_embedded_test_root(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            roots = Path(temporary) / "trust-roots.json"
            roots.write_text(
                json.dumps(
                    {
                        "roots": [
                            {
                                "id": "test-only-do-not-trust",
                                "publicKey": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                                "status": "active",
                            }
                        ],
                        "releaseKeys": [],
                    }
                ),
                encoding="utf-8",
            )

            # Act / Assert
            with self.assertRaisesRegex(publish_plugin_packages.PublicationError, "test-only"):
                publish_plugin_packages.validate_release_roots(roots)

    def test_release_guard_rejects_missing_production_roots(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            roots = Path(temporary) / "trust-roots.json"
            roots.write_text(
                json.dumps({"roots": [], "releaseKeys": []}),
                encoding="utf-8",
            )

            # Act / Assert
            with self.assertRaisesRegex(
                publish_plugin_packages.PublicationError,
                "must declare at least one root",
            ):
                publish_plugin_packages.validate_release_roots(roots)

    def test_release_build_matrix_covers_the_catalog_and_fails_closed_for_unsupported_lanes(
        self,
    ) -> None:
        # Arrange
        workflow = WORKFLOW.read_text(encoding="utf-8")
        matrix_step = workflow[
            workflow.index("  prepare-plugin-matrix:"):workflow.index("  build-plugin-sidecars:")
        ]
        catalog = publish_plugin_packages.load_catalog(
            ROOT / "plugins/manager/publication-catalog.json"
        )
        expected_variants = sum(
            len(variant["targets"])
            for package in catalog["packages"]
            for variant in package["variants"]
        )

        # Act
        publish_plugin_packages.validate_catalog(catalog)

        # Assert
        self.assertEqual(expected_variants, 87)
        self.assertIn('for package in catalog["packages"]:', matrix_step)
        self.assertIn('for variant in package["variants"]:', matrix_step)
        self.assertIn('for target in variant["targets"]:', matrix_step)
        self.assertIn('variant["lane"] != "native"', matrix_step)
        build_job = workflow[
            workflow.index("  build-plugin-sidecars:"):workflow.index("  package-plugin-artifacts:")
        ]
        build_helper = (ROOT / "scripts/release/build_plugin_sidecars.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('python3 scripts/release/build_plugin_sidecars.py "$TARGET"', build_job)
        self.assertIn('"buildFeatures": package.get("buildFeatures", [])', build_helper)
        self.assertIn('feature_args = ["--features", ",".join(features)] if features else []', build_helper)
        self.assertIn("plugin publication catalog produced an empty target matrix", matrix_step)

    def test_release_job_uploads_and_verifies_immutable_public_assets_before_signing(self) -> None:
        # Arrange
        workflow = WORKFLOW.read_text(encoding="utf-8")
        section = workflow[workflow.index("  publish-plugins:"):workflow.index("  deploy-plugin-registry:")]
        asset_release = workflow[
            workflow.index("  publish-release-assets:"):workflow.index("  publish-native-runtimes:")
        ]

        # Act
        draft_upload = asset_release.index("Upload signed inventory without replacing existing release assets")
        release_upload_command = asset_release.index(
            'gh release upload "$RELEASE_TAG" "${upload_assets[@]}"'
        )
        release_asset_verify = asset_release.index("Download and verify the release inventory")
        plugin_assets_present = section.index("Confirm plugin assets are present in the signed release inventory")
        public_verify = section.index("Verify public plugin asset hashes and bytes")
        build_index = section.index("Build signed plugin index after public asset verification")
        sign = section.index("Sign plugin index when a registry key is configured")

        # Assert
        self.assertLess(draft_upload, release_upload_command)
        self.assertLess(release_upload_command, release_asset_verify)
        self.assertLess(plugin_assets_present, public_verify)
        self.assertLess(public_verify, build_index)
        self.assertLess(build_index, sign)
        self.assertIn("gh release upload", asset_release)
        self.assertNotIn("--clobber", section)
        self.assertIn("gh release download", section)
        self.assertIn("cmp", section)

    def test_registry_pages_deployment_keeps_the_existing_site_and_follows_signature_verification(self) -> None:
        # Arrange
        workflow = WORKFLOW.read_text(encoding="utf-8")
        section = workflow[workflow.index("  publish-plugins:"):]

        # Act
        verify = section.index("Verify plugin index signature")
        pages = section.index("Deploy signed plugin index to GitHub Pages")

        # Assert
        self.assertLess(verify, pages)
        self.assertIn("previous-site", section)
        self.assertIn("actions/upload-pages-artifact@", section)
        self.assertIn("actions/deploy-pages@", section)


if __name__ == "__main__":
    unittest.main()
