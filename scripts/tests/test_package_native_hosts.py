#!/usr/bin/env python3
import importlib.util
import json
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/release/package_native_hosts.py"
SPEC = importlib.util.spec_from_file_location("package_native_hosts", SCRIPT)
assert SPEC is not None
assert SPEC.loader is not None
package_native_hosts = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(package_native_hosts)


class PackageNativeHostsTests(unittest.TestCase):
    def test_current_target_detects_linux_libc_from_loader_and_runtime(self) -> None:
        with patch.object(package_native_hosts.platform, "machine", return_value="x86_64"), patch.object(
            package_native_hosts.platform, "system", return_value="Linux"
        ), patch.object(package_native_hosts.Path, "is_file", new=lambda path: str(path) == "/lib/ld-musl-x86_64.so.1"), patch.object(
            package_native_hosts.platform, "libc_ver", return_value=("", "")
        ):
            self.assertEqual(package_native_hosts.current_target(), "x86_64-unknown-linux-musl")

        with patch.object(package_native_hosts.platform, "machine", return_value="x86_64"), patch.object(
            package_native_hosts.platform, "system", return_value="Linux"
        ), patch.object(package_native_hosts.Path, "is_file", return_value=False), patch.object(
            package_native_hosts.platform, "libc_ver", return_value=("glibc", "2.39")
        ):
            self.assertEqual(package_native_hosts.current_target(), "x86_64-unknown-linux-gnu")

        with patch.object(package_native_hosts.platform, "machine", return_value="x86_64"), patch.object(
            package_native_hosts.platform, "system", return_value="Linux"
        ), patch.object(package_native_hosts.Path, "is_file", return_value=False), patch.object(
            package_native_hosts.platform, "libc_ver", return_value=("", "")
        ):
            self.assertIsNone(package_native_hosts.current_target())

    def test_universal_manifest_capabilities_match_compiled_features(self) -> None:
        manifest = tomllib.loads((ROOT / "apps/loopback/Cargo.toml").read_text(encoding="utf-8"))
        service_features = set(manifest["features"]["service"])
        universal_features = set(manifest["features"]["universal"])
        declared = set(package_native_hosts.PROFILE_CAPABILITIES["service"])
        runtime = set(package_native_hosts.PROFILE_CAPABILITIES["runtime"])
        testing = set(package_native_hosts.PROFILE_CAPABILITIES["testing"])
        service_capabilities = declared - runtime
        expected_service_features = {
            "runtime",
            "alloc-jemalloc",
            "flektor-sdk/decimal",
            "dep:flektor-data-validation",
            "dep:flektor-decision-table",
            "dep:flektor-provider-cache",
            "flektor-provider-cache/cache-redis",
            "dep:flektor-provider-http",
            "telemetry-otlp",
        }
        self.assertIn("service", package_native_hosts.PROFILES)
        self.assertEqual(
            runtime,
            {
                "graph",
                "code",
                "component-manager",
                "postgres",
                "workflow-circuit-breaker-control",
            },
        )
        self.assertEqual(testing, runtime | {"testing-session"})
        self.assertIn(
            "workflow-circuit-breaker-control",
            package_native_hosts.ARTIFACT_CAPABILITIES,
        )
        self.assertEqual(
            service_capabilities,
            {"http", "cache-redis", "data-validation", "decision-table", "decimal", "telemetry-otlp"},
        )
        self.assertEqual(service_features, expected_service_features)
        self.assertEqual(universal_features, {"service", "test-session"})

    def test_local_bridge_build_embeds_the_manifest_source_revision(self) -> None:
        # Arrange
        revision = "a" * 40
        target = "aarch64-apple-darwin"
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.dylib"
            library.write_bytes(b"bridge")

            # Act
            with patch.dict(
                package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "0"}
            ):
                with patch.object(package_native_hosts.subprocess, "run") as run, patch.object(
                    package_native_hosts, "build_current_process_host"
                ) as process_host_build:
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_target(target, library, revision)

            # Assert
            run.assert_called_once()
            command = run.call_args.args[0]
            self.assertIn("--lib", command)
            self.assertNotIn("--bin", command)
            self.assertIn("--no-default-features", command)
            self.assertIn(package_native_hosts.CARGO_PACKAGE, command)
            self.assertEqual(command[command.index("--features") + 1], "universal")
            self.assertIn(target, command)
            self.assertEqual(
                run.call_args.kwargs["env"]["FLEKTOR_SOURCE_REVISION"], revision
            )
            self.assertEqual(
                run.call_args.kwargs["env"]["CARGO_PROFILE_RELEASE_STRIP"], "none"
            )
            self.assertEqual(run.call_args.kwargs["cwd"], ROOT)
            process_host_build.assert_called_once_with(
                target,
                library.parent / package_native_hosts.PROCESS_HOST_BY_TARGET[target],
                revision,
                "universal",
            )

    def test_non_macos_bridge_build_preserves_the_configured_strip_profile(self) -> None:
        # Arrange
        revision = "b" * 40
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.so"
            library.write_bytes(b"bridge")

            # Act
            with patch.dict(
                package_native_hosts.os.environ,
                {
                    "FLEKTOR_SKIP_NATIVE_BUILD": "0",
                    "CARGO_PROFILE_RELEASE_STRIP": "symbols",
                },
            ):
                with patch.object(package_native_hosts.subprocess, "run") as run, patch.object(
                    package_native_hosts, "build_current_process_host"
                ):
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_target(
                        "x86_64-unknown-linux-gnu", library, revision
                    )

            # Assert
            self.assertEqual(
                run.call_args.kwargs["env"]["CARGO_PROFILE_RELEASE_STRIP"], "symbols"
            )

    def test_musl_builds_disable_static_crt_for_bridge_and_process_host(self) -> None:
        target = "x86_64-unknown-linux-musl"
        revision = "c" * 40
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.so"
            process_host = Path(directory) / "flektor-engine-host"
            library.write_bytes(b"bridge")
            process_host.write_bytes(b"process host")

            with patch.dict(package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "0"}):
                with patch.object(package_native_hosts.subprocess, "run") as run, patch.object(
                    package_native_hosts, "build_current_process_host"
                ):
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_target(target, library, revision)
                    bridge_environment = run.call_args.kwargs["env"]
                    self.assertIn("-C target-feature=-crt-static", bridge_environment["RUSTFLAGS"])

                with patch.object(package_native_hosts.subprocess, "run") as run:
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_process_host(target, process_host, revision, "universal")
                    process_environment = run.call_args.kwargs["env"]
                    self.assertIn("-C target-feature=-crt-static", process_environment["RUSTFLAGS"])

    def test_a_failed_or_missing_bridge_build_is_reported(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "libflektor_host_loopback.dylib"
            with patch.dict(
                package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "0"}
            ), patch.object(package_native_hosts.subprocess, "run") as run:
                # Act / Assert
                run.return_value.returncode = 1
                with self.assertRaisesRegex(RuntimeError, "Core bridge library"):
                    package_native_hosts.build_current_target("aarch64-apple-darwin", missing, "a" * 40)
                run.return_value.returncode = 0
                with self.assertRaises(FileNotFoundError):
                    package_native_hosts.build_current_target("aarch64-apple-darwin", missing, "a" * 40)

    def test_skip_native_build_does_not_invoke_cargo(self) -> None:
        # Arrange / Act
        with patch.dict(
            package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "1"}
        ), patch.object(package_native_hosts.subprocess, "run") as run:
            package_native_hosts.build_current_target(
                "aarch64-apple-darwin", Path("/missing"), "a" * 40
            )

        # Assert
        run.assert_not_called()

    def test_support_matrix_declares_library_and_process_profiles(self) -> None:
        # Arrange
        support = package_native_hosts.SUPPORT

        # Act
        libraries = package_native_hosts.LIBRARY_BY_TARGET

        # Assert
        self.assertEqual(support["bridge"], "flektor.core-bridge")
        self.assertEqual(support["abiVersion"], 2)
        self.assertEqual(support["abiMinor"], 3)
        self.assertEqual(support["profiles"], ["runtime", "testing", "service"])
        self.assertEqual(support["processHost"]["cargoBin"], "flektor-engine-host")
        self.assertEqual(support["processHost"]["profiles"], ["runtime", "service"])
        self.assertEqual(support["artifact"]["profile"], "universal")
        self.assertEqual(support["artifact"]["featureSet"], "universal")
        self.assertEqual(
            len(package_native_hosts.TARGETS),
            sum(1 for target in support["targets"] if target.get("release", True)),
        )
        self.assertEqual(len(set(package_native_hosts.TARGETS)), len(package_native_hosts.TARGETS))
        for target, library in libraries.items():
            suffix = target.split("-", 1)[1]
            expected = (
                "libflektor_host_loopback.dylib"
                if suffix == "apple-darwin"
                else "libflektor_host_loopback.so"
                if suffix in {"unknown-linux-gnu", "unknown-linux-musl"}
                else "flektor_host_loopback.dll"
            )
            self.assertEqual(library, expected)

    def test_musl_targets_are_supported_and_have_release_size_budgets(self) -> None:
        support = package_native_hosts.SUPPORT
        targets = {target["triple"]: target for target in support["targets"]}
        conformance = json.loads(
            (ROOT / "sdk/metadata/conformance/native-bridge-conformance.json").read_text(encoding="utf-8")
        )
        budgets = json.loads((ROOT / "scripts/config/size-budgets.json").read_text(encoding="utf-8"))["artifacts"]
        musl_targets = {
            "x86_64-unknown-linux-musl": "ubuntu-24.04",
            "aarch64-unknown-linux-musl": "ubuntu-24.04-arm",
        }

        self.assertEqual(conformance["unsupportedTargets"], [])
        for triple, runner in musl_targets.items():
            self.assertEqual(targets[triple]["abi"], "musl")
            self.assertEqual(targets[triple]["runner"], runner)
            self.assertIn(triple, conformance["supportedTargets"])
            self.assertEqual(targets[triple]["library"], "libflektor_host_loopback.so")
            self.assertEqual(budgets[f"bridge/{triple}/universal"]["mode"], "hard-ceiling")

    def test_source_paths_requires_known_targets_and_string_paths(self) -> None:
        # Arrange
        valid = json.dumps({"aarch64-apple-darwin/universal": "/tmp/lib.dylib"})
        invalid_target = json.dumps({"unknown-target": "/tmp/lib"})
        invalid_path = json.dumps({"aarch64-apple-darwin": 3})

        # Act / Assert
        with patch.dict(package_native_hosts.os.environ, {"FLEKTOR_BRIDGE_LIBRARIES": valid}):
            self.assertEqual(
                package_native_hosts.source_paths(),
                {"aarch64-apple-darwin": Path("/tmp/lib.dylib")},
            )
        for raw in (invalid_target, invalid_path):
            with patch.dict(package_native_hosts.os.environ, {"FLEKTOR_BRIDGE_LIBRARIES": raw}):
                with self.assertRaises(ValueError):
                    package_native_hosts.source_paths()
        with patch.dict(package_native_hosts.os.environ, {}, clear=True):
            self.assertEqual(package_native_hosts.source_paths(), {})

    def test_local_target_build_refreshes_existing_artifacts_for_the_packaged_revision(self) -> None:
        # Arrange
        revision = "d" * 40
        target = "aarch64-apple-darwin"
        library_name = "libflektor_host_loopback.dylib"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "LICENSE").write_text("Flektor license text\n", encoding="utf-8")
            stale_artifact = (
                root
                / "target/native-host-artifacts"
                / f"native-host-{target}-universal"
                / library_name
            )
            stale_artifact.parent.mkdir(parents=True)
            stale_artifact.write_bytes(b"stale bridge")
            support = dict(package_native_hosts.SUPPORT)
            support["supportedTargets"] = [target]

            def write_fresh_bridge(build_target: str, library: Path, source_revision: str) -> None:
                library.parent.mkdir(parents=True, exist_ok=True)
                library.write_bytes(b"fresh bridge")

            def write_fresh_process_host(build_target: str, executable: Path, source_revision: str) -> None:
                executable.parent.mkdir(parents=True, exist_ok=True)
                executable.write_bytes(b"fresh process Host")

            with patch.multiple(
                package_native_hosts,
                ROOT=root,
                SUPPORT=support,
                TARGETS=[target],
                LIBRARY_BY_TARGET={target: library_name},
            ), patch.object(package_native_hosts, "current_target", return_value=target), patch.object(
                package_native_hosts, "build_current_target", side_effect=write_fresh_bridge
            ) as build, patch.object(
                package_native_hosts,
                "build_current_process_host",
                side_effect=write_fresh_process_host,
            ) as process_build, patch.dict(
                package_native_hosts.os.environ,
                {
                    "FLEKTOR_SOURCE_REVISION": revision,
                },
                clear=True,
            ):
                # Act
                package_native_hosts.main()

            manifest = json.loads(
                (root / "target/sdk-host-assets/manifest.json").read_text(encoding="utf-8")
            )
            expected_library = (
                root
                / "target/native-host-build"
                / target
                / "universal"
                / target
                / "release"
                / library_name
            )
            expected_process_host = (
                root
                / "target/native-host-build"
                / target
                / "universal"
                / target
                / "release"
                / package_native_hosts.PROCESS_HOST_BY_TARGET[target]
            )

            # Assert
            build.assert_called_once_with(target, expected_library, revision)
            process_build.assert_called_once_with(target, expected_process_host, revision)
            self.assertEqual(len(manifest["entries"]), len(package_native_hosts.PROFILES))
            self.assertEqual(len({entry["asset"] for entry in manifest["entries"]}), 1)
            self.assertEqual(
                manifest["entries"][0]["librarySha256"],
                package_native_hosts.hashlib.sha256(b"fresh bridge").hexdigest(),
            )

    def test_release_manifest_binds_exact_bridge_bytes_across_all_sdks(self) -> None:
        # Arrange
        revision = "c" * 40
        target = "aarch64-apple-darwin"
        payload = b"verified runtime bridge bytes"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "LICENSE").write_text("Flektor license text\n", encoding="utf-8")
            universal_source = root / "release/universal/libflektor_host_loopback.dylib"
            universal_source.parent.mkdir(parents=True)
            universal_source.write_bytes(payload)
            process_host_source = root / "release/universal/flektor-engine-host"
            process_host_source.write_bytes(b"verified process Host executable")
            source_map = json.dumps({target: str(universal_source)})
            support = dict(package_native_hosts.SUPPORT)
            support["supportedTargets"] = [target]
            with patch.multiple(
                package_native_hosts,
                ROOT=root,
                SUPPORT=support,
                TARGETS=[target],
                SDK_VERSION="1.0.0",
                LIBRARY_BY_TARGET={target: universal_source.name},
                PROCESS_HOST_BY_TARGET={target: process_host_source.name},
            ), patch.dict(
                package_native_hosts.os.environ,
                {
                    "FLEKTOR_BRIDGE_LIBRARIES": source_map,
                    "FLEKTOR_PROCESS_HOSTS": json.dumps({target: str(process_host_source)}),
                    "FLEKTOR_SOURCE_REVISION": revision,
                    "FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES": "1",
                    "FLEKTOR_RELEASE_TAG": "v1.0.0",
                },
            ):
                # Act
                package_native_hosts.main()

            central_manifest = json.loads(
                (root / "target/sdk-host-assets/manifest.json").read_text(encoding="utf-8")
            )
            release_manifest = json.loads(
                (root / "target/release-artifacts/native/native-host-manifest.json").read_text(
                    encoding="utf-8"
                )
            )
            destinations = (
                root / "sdk/typescript/packages/sdk/dist/bin/manifest.json",
            )
            embedded_assets = root / "sdk/typescript/packages/sdk/dist/native-host"

            # Assert
            expected_hash = package_native_hosts.hashlib.sha256(payload).hexdigest()
            self.assertEqual(central_manifest["profiles"], ["runtime", "testing", "service"])
            self.assertEqual(central_manifest["supportedTargets"], [target])
            self.assertEqual(len(central_manifest["entries"]), 3)
            self.assertTrue(all("url" not in entry for entry in central_manifest["entries"]))
            self.assertTrue(
                all(
                    entry["packagePath"] == f"native-host/{entry['asset']}"
                    for entry in central_manifest["entries"]
                )
            )
            self.assertEqual(
                {path.name for path in embedded_assets.iterdir()},
                {f"flektor-native-host-{target}-universal.zip"},
            )
            self.assertEqual(len(release_manifest["entries"]), 3)
            for entry in release_manifest["entries"]:
                self.assertEqual(
                    entry["url"],
                    f"https://github.com/{support['repository']}/releases/download/"
                    f"v1.0.0/{entry['asset']}",
                )
            service_entry = next(entry for entry in central_manifest["entries"] if entry["profile"] == "service")
            self.assertEqual(service_entry["processHostSha256"], package_native_hosts.hashlib.sha256(
                process_host_source.read_bytes()
            ).hexdigest())
            self.assertTrue(all(entry["sourceRevision"] == revision for entry in central_manifest["entries"]))
            self.assertEqual(central_manifest["entries"][0]["librarySha256"], expected_hash)
            self.assertEqual(
                central_manifest["entries"][0]["processHostSha256"],
                package_native_hosts.hashlib.sha256(
                    process_host_source.read_bytes()
                ).hexdigest(),
            )
            self.assertEqual(
                central_manifest["entries"][0]["capabilities"],
                [
                    "graph",
                    "code",
                    "component-manager",
                    "postgres",
                    "workflow-circuit-breaker-control",
                ],
            )
            self.assertEqual(
                central_manifest["entries"][1]["capabilities"],
                [
                    "graph",
                    "code",
                    "component-manager",
                    "postgres",
                    "workflow-circuit-breaker-control",
                    "testing-session",
                ],
            )
            self.assertEqual(
                len({entry["sha256"] for entry in central_manifest["entries"]}),
                1,
            )
            self.assertEqual(
                central_manifest["entries"][1]["artifactProfile"],
                "universal",
            )
            self.assertNotIn("processHost", central_manifest["entries"][1])
            for manifest_path in destinations:
                self.assertEqual(
                    json.loads(manifest_path.read_text(encoding="utf-8")), central_manifest
                )
                self.assertEqual([item.name for item in manifest_path.parent.iterdir()], ["manifest.json"])
            for entry in central_manifest["entries"]:
                archive_path = root / "target/sdk-host-assets" / entry["asset"]
                self.assertEqual(archive_path.stat().st_size, entry["bytes"])
                with package_native_hosts.zipfile.ZipFile(archive_path) as archive:
                    self.assertEqual(
                        set(archive.namelist()),
                        {
                            entry["library"],
                            entry["artifactProcessHost"],
                            "bridge-manifest.json",
                            "provenance.json",
                            "THIRD-PARTY-NOTICES.txt",
                            "LICENSE",
                        },
                    )
                    self.assertEqual(archive.read("LICENSE"), b"Flektor license text\n")


if __name__ == "__main__":
    unittest.main()
