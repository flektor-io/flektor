#!/usr/bin/env python3
import importlib.util
import json
import os
import subprocess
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
RECORD_SPEC = importlib.util.spec_from_file_location(
    "native_build_record", ROOT / "scripts/release/native_build_record.py"
)
assert RECORD_SPEC is not None and RECORD_SPEC.loader is not None
native_build_record = importlib.util.module_from_spec(RECORD_SPEC)
RECORD_SPEC.loader.exec_module(native_build_record)


class PackageNativeHostsTests(unittest.TestCase):
    def _write_native_build_record(self, root: Path, library_bytes: bytes = b"bridge") -> tuple[Path, Path, Path]:
        root.mkdir(parents=True, exist_ok=True)
        library = root / "libflektor_host_loopback.so"
        process_host = root / "flektor-process-host"
        record = root / "build-record.json"
        library.write_bytes(library_bytes)
        process_host.write_bytes(b"launcher")
        native_build_record.write_record(
            record_path=record,
            source_revision="a" * 40,
            target="aarch64-unknown-linux-musl",
            rustc_version="rustc 1.100.1\nhost: aarch64-unknown-linux-musl\n",
            library=library,
            process_host=process_host,
            command=["scripts/release/build_native_host_alpine.sh"],
            builder_paths=["/workspace", "/usr/local/cargo", "/usr/local/rustup"],
            docker_image="rust:1.100.1-alpine",
            docker_image_digest=f"rust@sha256:{'b' * 64}",
        )
        return record, library, process_host

    def test_native_build_record_verifies_commit_digest_size_and_linux_image_digest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, library, process_host = self._write_native_build_record(
                Path(directory) / "native"
            )

            record = native_build_record.verify_record(
                record_path, expected_source_revision="a" * 40
            )

            self.assertEqual(record["target"], "aarch64-unknown-linux-musl")
            self.assertEqual(record["dockerImage"]["digest"], f"rust@sha256:{'b' * 64}")
            self.assertEqual(record["artifacts"]["library"]["bytes"], library.stat().st_size)
            self.assertEqual(record["artifacts"]["processHost"]["bytes"], process_host.stat().st_size)

    def test_native_build_record_rejects_a_different_release_commit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, _, _ = self._write_native_build_record(Path(directory) / "native")

            with self.assertRaisesRegex(ValueError, "source revision"):
                native_build_record.verify_record(record_path, expected_source_revision="c" * 40)

    def test_native_build_record_rejects_a_changed_artifact_digest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, library, _ = self._write_native_build_record(Path(directory) / "native")
            library.write_bytes(b"BRIDGE")

            with self.assertRaisesRegex(ValueError, "digest"):
                native_build_record.verify_record(record_path)

    def test_native_build_record_rejects_a_missing_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, library, _ = self._write_native_build_record(Path(directory) / "native")
            library.unlink()

            with self.assertRaisesRegex(FileNotFoundError, "missing"):
                native_build_record.verify_record(record_path)

    def test_native_build_record_rejects_builder_paths_in_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, library, _ = self._write_native_build_record(
                Path(directory) / "native", b"binary references /workspace/source/file.rs"
            )

            with self.assertRaisesRegex(ValueError, "builder path"):
                native_build_record.verify_record(record_path)

    def test_packager_can_require_and_verify_native_build_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            record_path, library, process_host = self._write_native_build_record(
                Path(directory) / "native"
            )
            with patch.dict(
                package_native_hosts.os.environ,
                {"FLEKTOR_REQUIRE_NATIVE_BUILD_RECORDS": "1"},
            ):
                package_native_hosts.verify_native_build_record(
                    "aarch64-unknown-linux-musl",
                    library,
                    process_host,
                    "a" * 40,
                    [],
                )

                record_path.unlink()
                with self.assertRaisesRegex(FileNotFoundError, "required"):
                    package_native_hosts.verify_native_build_record(
                        "aarch64-unknown-linux-musl",
                        library,
                        process_host,
                        "a" * 40,
                        [],
                    )

    def test_local_builder_writes_a_native_build_record_without_a_docker_digest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "native"
            root.mkdir()
            library = root / "libflektor_host_loopback.dylib"
            process_host = root / "flektor-process-host"
            library.write_bytes(b"bridge")
            process_host.write_bytes(b"launcher")

            package_native_hosts.write_local_build_record(
                "aarch64-apple-darwin", "a" * 40, library, process_host
            )

            record = native_build_record.verify_record(
                root / "build-record.json", expected_source_revision="a" * 40
            )
            self.assertIsNone(record["dockerImage"])
            self.assertFalse((root / ".rustc-vV.txt").exists())

    def test_a_local_linux_build_has_no_record_and_cannot_be_released(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            library = root / "libflektor_host_loopback.so"
            process_host = root / "flektor-process-host"
            library.write_bytes(b"bridge")
            process_host.write_bytes(b"launcher")
            (root / "build-record.json").write_text("{}", encoding="utf-8")
            target = "x86_64-unknown-linux-gnu"

            package_native_hosts.write_local_build_record(target, "a" * 40, library, process_host)

            self.assertFalse((root / "build-record.json").exists())
            package_native_hosts.verify_native_build_record(target, library, process_host, "a" * 40, [])
            with patch.dict("os.environ", {"FLEKTOR_REQUIRE_NATIVE_BUILD_RECORDS": "1"}):
                with self.assertRaisesRegex(FileNotFoundError, "required"):
                    package_native_hosts.verify_native_build_record(
                        target, library, process_host, "a" * 40, []
                    )

    def test_local_build_flags_remap_checkout_cargo_and_rustup_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = {
                "RUSTFLAGS": "-C opt-level=2",
                "CARGO_HOME": str(root / "cargo home"),
                "RUSTUP_HOME": str(root / "rust home"),
            }

            flags = package_native_hosts.remapped_rustflags(
                environment, ("-C", "target-feature=-crt-static")
            )

            self.assertIn("-C", flags)
            self.assertIn("opt-level=2", flags)
            self.assertIn("target-feature=-crt-static", flags)
            remaps = {
                flags[index + 1]
                for index, value in enumerate(flags[:-1])
                if value == "--remap-path-prefix"
            }
            self.assertEqual(
                remaps,
                {
                    f"{ROOT}=/flektor",
                    f"{(root / 'cargo home').resolve()}=/cargo",
                    f"{(root / 'rust home').resolve()}=/rustup",
                },
            )
            self.assertFalse(any("'" in flag for flag in flags))
            build_environment = environment.copy()
            package_native_hosts.apply_remapped_rustflags(build_environment)
            self.assertNotIn("RUSTFLAGS", build_environment)
            self.assertEqual(
                build_environment["CARGO_ENCODED_RUSTFLAGS"].split("\x1f"),
                list(package_native_hosts.remapped_rustflags(environment)),
            )
            encoded_environment = environment | {
                "CARGO_ENCODED_RUSTFLAGS": "-C\x1fopt-level=1"
            }
            encoded_flags = package_native_hosts.remapped_rustflags(encoded_environment)
            self.assertIn("opt-level=1", encoded_flags)
            self.assertNotIn("opt-level=2", encoded_flags)

    def test_linux_docker_build_wrappers_work_without_runner_temp_and_use_external_build_root(self) -> None:
        for script_name, target, expected_flags in (
            (
                "build_native_host_glibc.sh",
                "x86_64-unknown-linux-gnu",
                (
                    "/workspace=/flektor",
                    "/rust-home/.cargo=/cargo",
                    "/rust-home/.rustup=/rustup",
                ),
            ),
            (
                "build_native_host_glibc.sh",
                "aarch64-unknown-linux-gnu",
                (
                    "/workspace=/flektor",
                    "/rust-home/.cargo=/cargo",
                    "/rust-home/.rustup=/rustup",
                ),
            ),
            (
                "build_native_host_alpine.sh",
                "x86_64-unknown-linux-musl",
                (
                    "/workspace=/flektor",
                    "/usr/local/cargo=/cargo",
                    "/usr/local/rustup=/rustup",
                    "target-feature=-crt-static",
                ),
            ),
        ):
            with self.subTest(script=script_name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                docker_bin = root / "bin"
                docker_bin.mkdir()
                argument_log = root / "docker-args.json"
                docker = docker_bin / "docker"
                docker.write_text(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys\n"
                    "from pathlib import Path\n"
                    "args = sys.argv[1:]\n"
                    "if args[:2] == ['image', 'inspect']:\n"
                    "    print('quay.io/example@sha256:' + 'b' * 64)\n"
                    "    raise SystemExit(0)\n"
                    "Path(os.environ['DOCKER_ARGUMENT_LOG']).write_text(json.dumps(args))\n"
                    "if not args or args[0] != 'run':\n"
                    "    raise SystemExit(0)\n"
                    "target = next(args[index + 1].split('=', 1)[1] for index, value in enumerate(args[:-1]) if value in ('-e', '--env') and args[index + 1].startswith('TARGET='))\n"
                    "profile = next(args[index + 1].split('=', 1)[1] for index, value in enumerate(args[:-1]) if value in ('-e', '--env') and args[index + 1].startswith('ARTIFACT_PROFILE='))\n"
                    "build_root = next(Path(args[index + 1].split(':', 1)[0]) for index, value in enumerate(args[:-1]) if value in ('-v', '--volume') and args[index + 1].endswith(':/native-build'))\n"
                    "artifact_dir = build_root / target / profile / target / 'release'\n"
                    "artifact_dir.mkdir(parents=True, exist_ok=True)\n"
                    "(artifact_dir / 'libflektor_host_loopback.so').write_bytes(b'bridge')\n"
                    "(artifact_dir / 'flektor-process-host').write_bytes(b'launcher')\n"
                    "(artifact_dir / '.rustc-vV.txt').write_text('rustc 1.100.1\\nhost: ' + target + '\\n')\n",
                    encoding="utf-8",
                )
                docker.chmod(0o755)
                build_root = root / "external-build-root"
                runner_temp = root / "runner-temp"
                cargo_home = root / "cargo-home"
                environment = os.environ.copy()
                environment.pop("RUNNER_TEMP", None)
                environment.update(
                    {
                        "PATH": f"{docker_bin}{os.pathsep}{environment.get('PATH', '')}",
                        "TMPDIR": str(runner_temp),
                        "CARGO_HOME": str(cargo_home),
                        "FLEKTOR_NATIVE_BUILD_ROOT": str(build_root),
                        "DOCKER_ARGUMENT_LOG": str(argument_log),
                    }
                )
                script = ROOT / "scripts/release" / script_name

                subprocess.run(
                    ["bash", str(script), target, "universal", "a" * 40],
                    cwd=ROOT,
                    env=environment,
                    check=True,
                    capture_output=True,
                    text=True,
                )

                arguments = json.loads(argument_log.read_text(encoding="utf-8"))
                if script_name == "build_native_host_glibc.sh":
                    self.assertIn("--platform", arguments)
                    expected_platform = "linux/amd64" if target.startswith("x86_64-") else "linux/arm64"
                    self.assertIn(expected_platform, arguments)
                self.assertIn(f"{build_root.resolve()}:/native-build", arguments)
                self.assertIn(
                    f"CARGO_TARGET_DIR=/native-build/{target}/universal",
                    arguments,
                )
                rustflags = next(
                    value.removeprefix("RUSTFLAGS=")
                    for value in arguments
                    if value.startswith("RUSTFLAGS=")
                )
                for expected_flag in expected_flags:
                    self.assertIn(expected_flag, rustflags)
                if script_name == "build_native_host_glibc.sh":
                    self.assertTrue((runner_temp / "flektor-rust-home").is_dir())
                artifact_directory = (
                    build_root.resolve() / target / "universal" / target / "release"
                )
                record = native_build_record.verify_record(
                    artifact_directory / "build-record.json",
                    expected_source_revision="a" * 40,
                )
                self.assertEqual(record["target"], target)
                self.assertIsNotNone(record["dockerImage"]["digest"])
                self.assertFalse((artifact_directory / ".rustc-vV.txt").exists())

    def test_staging_sdk_manifest_preserves_existing_bin_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest_path = root / "source/manifest.json"
            manifest_path.parent.mkdir()
            manifest_path.write_text('{"version":2}\n', encoding="utf-8")
            sdk_dist = root / "sdk/dist"
            bin_directory = sdk_dist / "bin"
            bin_directory.mkdir(parents=True)
            executable = bin_directory / "flektor.js"
            executable.write_text("#!/usr/bin/env node\n", encoding="utf-8")
            (bin_directory / "manifest.json").write_text(
                '{"version":1}\n', encoding="utf-8"
            )

            package_native_hosts.stage_sdk_manifest(manifest_path, sdk_dist)

            self.assertEqual(executable.read_text(encoding="utf-8"), "#!/usr/bin/env node\n")
            self.assertEqual(
                (bin_directory / "manifest.json").read_text(encoding="utf-8"),
                '{"version":2}\n',
            )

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
            "flektor-sdk/identity-oidc",
            "flektor-sdk/server",
            "dep:flektor-data-validation",
            "dep:flektor-decision-table",
            "dep:flektor-provider-cache",
            "flektor-provider-cache/cache-redis",
            "dep:flektor-provider-http",
            "telemetry-otlp",
            "flektor-sdk/audit",
            "flektor-sdk/vault",
            "flektor-sdk/redis",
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
            {"http", "cache-redis", "data-validation", "decision-table", "decimal", "telemetry-otlp", "adapter-audit", "adapter-vault", "adapter-oidc", "adapter-s3", "adapter-http-ingress", "adapter-redis"},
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
                package_native_hosts.os.environ,
                {
                    "FLEKTOR_SKIP_NATIVE_BUILD": "0",
                    "CARGO_PROFILE_RELEASE_STRIP": "symbols",
                },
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
                run.call_args.kwargs["env"]["CARGO_PROFILE_RELEASE_STRIP"], "symbols"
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

    def test_macos_library_postprocessing_runs_strip_sign_verify_and_load(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.dylib"
            library.write_bytes(b"fixture")
            commands = []

            def run(command, **kwargs):
                commands.append((command, kwargs))
                return package_native_hosts.subprocess.CompletedProcess(command, 0)

            package_native_hosts.postprocess_darwin_library(library, run)

            self.assertEqual(
                [command[0] for command, _ in commands[:3]],
                ["strip", "codesign", "codesign"],
            )
            self.assertEqual(commands[0][0][1:2], ["-x"])
            self.assertEqual(commands[1][0][1:4], ["--force", "--sign", "-"])
            self.assertEqual(commands[2][0][1:3], ["--verify", "--strict"])
            self.assertEqual(commands[3][0][1], "-c")
            self.assertIn("flektor_loopback_host_abi_version", commands[3][0][2])
            self.assertEqual(len(commands), 4)

    def test_macos_library_postprocessing_stops_on_codesign_verification_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.dylib"
            library.write_bytes(b"fixture")
            commands = []

            def run(command, **kwargs):
                commands.append(command)
                return package_native_hosts.subprocess.CompletedProcess(
                    command, 1 if len(commands) == 3 else 0
                )

            with self.assertRaisesRegex(RuntimeError, "Unable to verify macOS bridge library"):
                package_native_hosts.postprocess_darwin_library(library, run)

            self.assertEqual(len(commands), 3)

    def test_musl_builds_disable_static_crt_for_bridge_and_process_host(self) -> None:
        target = "x86_64-unknown-linux-musl"
        revision = "c" * 40
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libflektor_host_loopback.so"
            process_host = Path(directory) / "flektor-process-host"
            library.write_bytes(b"bridge")
            process_host.write_bytes(b"process host")

            with patch.dict(package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "0"}):
                with patch.object(package_native_hosts.subprocess, "run") as run, patch.object(
                    package_native_hosts, "build_current_process_host"
                ):
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_target(target, library, revision)
                    bridge_environment = run.call_args.kwargs["env"]
                    bridge_flags = bridge_environment["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
                    self.assertIn("target-feature=-crt-static", bridge_flags)

                with patch.object(package_native_hosts.subprocess, "run") as run:
                    run.return_value.returncode = 0
                    package_native_hosts.build_current_process_host(target, process_host, revision, "universal")
                    process_environment = run.call_args.kwargs["env"]
                    process_command = run.call_args.args[0]
                    process_flags = process_environment["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
                    self.assertIn("target-feature=-crt-static", process_flags)
                    self.assertIn("flektor-app-process-launcher", process_command)
                    self.assertNotIn("--features", process_command)

    def test_process_launcher_build_fails_when_it_exceeds_two_mib(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            launcher = Path(directory) / "flektor-process-host"
            launcher.write_bytes(b"x" * (2 * 1024 * 1024 + 1))
            with patch.dict(package_native_hosts.os.environ, {"FLEKTOR_SKIP_NATIVE_BUILD": "0"}), patch.object(
                package_native_hosts.subprocess, "run"
            ) as run:
                run.return_value.returncode = 0
                with self.assertRaisesRegex(RuntimeError, "2 MiB"):
                    package_native_hosts.build_current_process_host(
                        "aarch64-apple-darwin", launcher, "a" * 40
                    )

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
        self.assertEqual(support["abiMinor"], 4)
        self.assertEqual(support["profiles"], ["runtime", "testing", "service"])
        self.assertEqual(support["processHost"]["cargoBin"], "flektor-process-host")
        self.assertEqual(support["processHost"]["profiles"], ["runtime", "service"])
        self.assertEqual(support["artifact"]["profile"], "universal")
        self.assertEqual(support["artifact"]["featureSet"], "universal")
        self.assertEqual(
            len(package_native_hosts.TARGETS),
            sum(1 for target in support["targets"] if target.get("release", True)),
        )
        conformance = json.loads(
            (ROOT / "sdk/metadata/conformance/native-bridge-conformance.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(len(package_native_hosts.TARGETS), 6)
        self.assertEqual(
            set(package_native_hosts.TARGETS), set(conformance["supportedTargets"])
        )
        self.assertEqual(len(package_native_hosts.TARGETS) * len(support["profiles"]), 18)
        self.assertNotIn("aarch64-pc-windows-msvc", package_native_hosts.TARGETS)
        self.assertNotIn("x86_64-apple-darwin", package_native_hosts.TARGETS)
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

    def test_all_musl_targets_are_supported_and_have_release_size_budgets(self) -> None:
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

        self.assertEqual(conformance["unsupportedTargets"], [
            "x86_64-apple-darwin",
            "aarch64-pc-windows-msvc",
        ])
        for triple, runner in musl_targets.items():
            self.assertEqual(targets[triple]["abi"], "musl")
            self.assertEqual(targets[triple]["runner"], runner)
            self.assertTrue(targets[triple].get("release", True))
            self.assertIn("npmPackage", targets[triple])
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
                package_native_hosts.platform, "system", return_value="Linux"
            ), patch.object(
                package_native_hosts, "build_current_target", side_effect=write_fresh_bridge
            ) as build, patch.object(
                package_native_hosts,
                "build_current_process_host",
                side_effect=write_fresh_process_host,
            ) as process_build, patch.dict(
                package_native_hosts.os.environ,
                {
                    # The rustc proxy needs its installation directories.
                    **{
                        name: package_native_hosts.os.environ[name]
                        for name in ("HOME", "USERPROFILE", "RUSTUP_HOME", "CARGO_HOME", "SYSTEMROOT")
                        if name in package_native_hosts.os.environ
                    },
                    "PATH": package_native_hosts.os.environ.get("PATH", ""),
                    "FLEKTOR_SOURCE_REVISION": revision,
                    "FLEKTOR_DARWIN_ARTIFACT_PREPARED": "1",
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
            self.assertEqual(
                len({json.dumps(entry["payload"], sort_keys=True) for entry in manifest["entries"]}),
                1,
            )
            self.assertEqual(
                manifest["entries"][0]["librarySha256"],
                package_native_hosts.hashlib.sha256(b"fresh bridge").hexdigest(),
            )

    def test_a_downloaded_local_target_artifact_is_staged_when_the_build_is_skipped(self) -> None:
        # Arrange
        target = "x86_64-unknown-linux-gnu"
        library_name = package_native_hosts.LIBRARY_BY_TARGET[target]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "LICENSE").write_text("Flektor license text\n", encoding="utf-8")
            downloaded = root / "target/native-host-artifacts/universal" / target / "release"
            downloaded.mkdir(parents=True)
            (downloaded / library_name).write_bytes(b"downloaded bridge")
            (downloaded / package_native_hosts.PROCESS_HOST_BY_TARGET[target]).write_bytes(b"host")
            environment = dict(package_native_hosts.os.environ)
            for name in ("CARGO_TARGET_DIR", "FLEKTOR_FORCE_NATIVE_BUILD"):
                environment.pop(name, None)
            environment.update(FLEKTOR_SKIP_NATIVE_BUILD="1", FLEKTOR_SOURCE_REVISION="e" * 40)

            # Act
            with patch.multiple(package_native_hosts, ROOT=root, TARGETS=[target]), patch.object(
                package_native_hosts, "current_target", return_value=target
            ), patch.dict(package_native_hosts.os.environ, environment, clear=True):
                package_native_hosts.main()

            # Assert
            manifest = json.loads(
                (root / "target/sdk-host-assets/manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(
                manifest["entries"][0]["librarySha256"],
                package_native_hosts.hashlib.sha256(b"downloaded bridge").hexdigest(),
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
            process_host_source = root / "release/universal/flektor-process-host"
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
            ), patch.object(
                package_native_hosts.platform, "system", return_value="Linux"
            ), patch.dict(
                package_native_hosts.os.environ,
                {
                    "FLEKTOR_BRIDGE_LIBRARIES": source_map,
                    "FLEKTOR_PROCESS_HOSTS": json.dumps({target: str(process_host_source)}),
                    "FLEKTOR_SOURCE_REVISION": revision,
                    "FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES": "1",
                    "FLEKTOR_RELEASE_TAG": "v1.0.0",
                    "FLEKTOR_DARWIN_ARTIFACT_PREPARED": "1",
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
            runtime_package = (
                root
                / "sdk/typescript/packages"
                / package_native_hosts.PACKAGE_BY_TARGET[target].split("/", 1)[1]
            )
            runtime_root = runtime_package / "runtime"

            # Assert
            expected_hash = package_native_hosts.hashlib.sha256(payload).hexdigest()
            self.assertEqual(
                central_manifest["schemaVersion"],
                support["sdkPackageManifestSchemaVersion"],
            )
            self.assertEqual(central_manifest["profiles"], ["runtime", "testing", "service"])
            self.assertEqual(central_manifest["supportedTargets"], [target])
            self.assertEqual(len(central_manifest["entries"]), 3)
            self.assertTrue(all("url" not in entry for entry in central_manifest["entries"]))
            self.assertTrue(all("asset" not in entry for entry in central_manifest["entries"]))
            self.assertTrue(all("packagePath" not in entry for entry in central_manifest["entries"]))
            declared_payloads = central_manifest["entries"][0]["payload"]
            runtime_manifest = json.loads(
                (runtime_root / "manifest.json").read_text(encoding="utf-8")
            )
            actual_payloads = {
                path.relative_to(runtime_root).as_posix()
                for path in runtime_root.rglob("*")
                if path.is_file()
            } - {"manifest.json"}
            self.assertFalse(embedded_assets.exists())
            self.assertEqual(runtime_manifest["supportedTargets"], [target])
            self.assertEqual(len(runtime_manifest["entries"]), 3)
            self.assertEqual(
                actual_payloads,
                {f"payload/{Path(item['file']).name}" for item in declared_payloads.values()},
            )
            for key, descriptor in declared_payloads.items():
                runtime_descriptor = runtime_manifest["entries"][0]["payload"][key]
                self.assertEqual(runtime_descriptor["sha256"], descriptor["sha256"])
                if "uncompressedSha256" in descriptor:
                    self.assertEqual(
                        runtime_descriptor["uncompressedSha256"],
                        descriptor["uncompressedSha256"],
                    )
                payload_path = runtime_root / runtime_descriptor["file"]
                self.assertEqual(
                    package_native_hosts.hashlib.sha256(payload_path.read_bytes()).hexdigest(),
                    descriptor["sha256"],
                )
            self.assertEqual(release_manifest["schemaVersion"], support["schemaVersion"])
            self.assertEqual(len(release_manifest["entries"]), 3)
            for entry in release_manifest["entries"]:
                self.assertEqual(
                    entry["url"],
                    f"https://github.com/{support['repository']}/releases/download/"
                    f"v1.0.0/{entry['asset']}",
                )
            service_entry = next(entry for entry in central_manifest["entries"] if entry["profile"] == "service")
            process_host_hash = package_native_hosts.hashlib.sha256(
                process_host_source.read_bytes()
            ).hexdigest()
            self.assertEqual(
                service_entry["payload"]["processHost"]["uncompressedSha256"],
                process_host_hash,
            )
            self.assertTrue(all(entry["sourceRevision"] == revision for entry in central_manifest["entries"]))
            self.assertEqual(central_manifest["entries"][0]["librarySha256"], expected_hash)
            self.assertEqual(
                central_manifest["entries"][0]["payload"]["library"]["uncompressedSha256"],
                expected_hash,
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
                central_manifest["entries"][1]["artifactProfile"],
                "universal",
            )
            self.assertNotIn("processHost", central_manifest["entries"][1])
            for manifest_path in destinations:
                self.assertEqual(
                    json.loads(manifest_path.read_text(encoding="utf-8")), central_manifest
                )
                self.assertEqual([item.name for item in manifest_path.parent.iterdir()], ["manifest.json"])
            for entry in release_manifest["entries"]:
                archive_path = root / "target/release-artifacts/native" / entry["asset"]
                self.assertEqual(archive_path.stat().st_size, entry["bytes"])
                self.assertEqual(
                    package_native_hosts.hashlib.sha256(archive_path.read_bytes()).hexdigest(),
                    entry["sha256"],
                )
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
