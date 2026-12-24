#!/usr/bin/env python3
"""Build native bridge release assets and SDK payload manifests."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shlex
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
SUPPORT_PATH = ROOT / "sdk/metadata/inventory/native-host-support.json"
SUPPORT = json.loads(SUPPORT_PATH.read_text(encoding="utf-8"))
TARGETS = [row["triple"] for row in SUPPORT["targets"] if row.get("release", True)]
PROFILES = tuple(SUPPORT["profiles"])
ARTIFACT_PROFILE = SUPPORT["artifact"]["profile"]
ARTIFACT_FEATURE_SET = SUPPORT["artifact"]["featureSet"]
ARTIFACT_CAPABILITIES = SUPPORT["artifact"]["capabilities"]
SDK_VERSION = SUPPORT["sdkVersion"]
SDK_MANIFEST_SCHEMA_VERSION = SUPPORT["sdkPackageManifestSchemaVersion"]
BRIDGE_MANIFEST_SCHEMA_VERSION = SUPPORT["schemaVersion"]
PAYLOAD_COMPRESSOR = Path(__file__).with_name("compress_native_payload.mjs")
NATIVE_BUILD_RECORD = Path(__file__).with_name("native_build_record.py")
CARGO_PACKAGE = SUPPORT["library"]["cargoPackage"]
LIBRARY_BY_TARGET = {row["triple"]: row["library"] for row in SUPPORT["targets"]}
PROCESS_HOST_BY_TARGET = {row["triple"]: row["processHost"] for row in SUPPORT["targets"]}
PACKAGE_BY_TARGET = {
    row["triple"]: row["npmPackage"]
    for row in SUPPORT["targets"]
    if row.get("release", True)
}
PROFILE_CAPABILITIES = SUPPORT["profileCapabilities"]


def native_cargo_target_root() -> Path:
    configured = os.environ.get("CARGO_TARGET_DIR")
    if configured:
        return Path(configured).resolve() / "native-host-build"
    return ROOT / "target/native-host-build"


def remapped_rustflags(
    environment: dict[str, str], extra_flags: tuple[str, ...] = ()
) -> tuple[str, ...]:
    if "CARGO_ENCODED_RUSTFLAGS" in environment:
        encoded_flags = environment["CARGO_ENCODED_RUSTFLAGS"]
        flags = encoded_flags.split("\x1f") if encoded_flags else []
    else:
        flags = shlex.split(environment.get("RUSTFLAGS", ""))
    cargo_home = Path(environment.get("CARGO_HOME", Path.home() / ".cargo")).expanduser().resolve()
    rustup_home = Path(environment.get("RUSTUP_HOME", Path.home() / ".rustup")).expanduser().resolve()
    for source, destination in (
        (ROOT.resolve(), "/flektor"),
        (cargo_home, "/cargo"),
        (rustup_home, "/rustup"),
    ):
        flags.extend(("--remap-path-prefix", f"{source}={destination}"))
    flags.extend(extra_flags)
    return tuple(flags)


def apply_remapped_rustflags(
    environment: dict[str, str], extra_flags: tuple[str, ...] = ()
) -> None:
    flags = remapped_rustflags(environment, extra_flags)
    environment.pop("RUSTFLAGS", None)
    environment["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(flags)


def write_local_build_record(
    target: str, revision: str, library: Path, process_host: Path
) -> None:
    if library.parent.resolve() != process_host.parent.resolve():
        raise ValueError("native library and process Host must share a build directory")
    record_path = library.parent / "build-record.json"
    if "-unknown-linux-" in target:
        # Only the container builders know the image digest that a Linux record must name.
        record_path.unlink(missing_ok=True)
        return
    rustc_version_path = library.parent / ".rustc-vV.txt"
    rustc_version = subprocess.run(
        ["rustc", "-vV"], cwd=ROOT, check=False, capture_output=True, text=True
    )
    if rustc_version.returncode != 0:
        raise RuntimeError("Unable to read the native builder rustc version")
    rustc_version_path.write_text(rustc_version.stdout, encoding="utf-8")
    command = [
        sys.executable,
        str(NATIVE_BUILD_RECORD),
        "write",
        "--record",
        str(record_path),
        "--source-revision",
        revision,
        "--target",
        target,
        "--rustc-version-file",
        str(rustc_version_path),
        "--library",
        str(library),
        "--process-host",
        str(process_host),
        "--command",
        "cargo build -p flektor-app-loopback --lib --features universal --release --locked",
        "--command",
        "cargo build -p flektor-app-process-launcher --bin flektor-process-host --release --locked",
        "--builder-path",
        str(ROOT),
    ]
    try:
        result = subprocess.run(command, cwd=ROOT, check=False, capture_output=True, text=True)
    finally:
        rustc_version_path.unlink(missing_ok=True)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "Unable to write the native build record")


def verify_native_build_record(
    target: str,
    source: Path,
    process_host: Path,
    revision: str,
    scan_files: list[Path],
) -> None:
    record_path = source.parent / "build-record.json"
    required = os.environ.get("FLEKTOR_REQUIRE_NATIVE_BUILD_RECORDS") == "1"
    if not record_path.is_file():
        if required:
            raise FileNotFoundError(f"native build record is required for {target}")
        return
    if source.parent.resolve() != process_host.parent.resolve():
        raise ValueError(f"native build record artifacts are split across directories for {target}")
    command = [
        sys.executable,
        str(NATIVE_BUILD_RECORD),
        "verify",
        "--record",
        str(record_path),
        "--expected-source-revision",
        revision,
    ]
    for path in scan_files:
        command.extend(("--scan-file", str(path)))
    result = subprocess.run(command, cwd=ROOT, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"native build record failed for {target}")
    record = json.loads(record_path.read_text(encoding="utf-8"))
    expected_files = {
        "library": source.resolve(),
        "processHost": process_host.resolve(),
    }
    for key, expected in expected_files.items():
        descriptor = record["artifacts"][key]
        recorded = (record_path.parent / descriptor["file"]).resolve()
        if recorded != expected:
            raise ValueError(f"native build record identifies the wrong {key} for {target}")


def current_target() -> str | None:
    machine = platform.machine().lower()
    architecture = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
    }.get(machine)
    if architecture is None:
        return None
    system = platform.system()
    if system == "Darwin":
        return f"{architecture}-apple-darwin"
    if system == "Windows":
        return f"{architecture}-pc-windows-msvc"
    if system == "Linux":
        if Path(f"/lib/ld-musl-{architecture}.so.1").is_file():
            return f"{architecture}-unknown-linux-musl"
        libc_name, _ = platform.libc_ver()
        if libc_name.lower() in {"glibc", "gnu libc"}:
            return f"{architecture}-unknown-linux-gnu"
    return None


def stage_sdk_manifest(manifest_path: Path, sdk_dist: Path) -> None:
    manifest_destination = sdk_dist / "bin"
    manifest_destination.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(manifest_path, manifest_destination / "manifest.json")


def postprocess_darwin_library(
    library_path: Path, command_runner: Any = None
) -> None:
    runner = command_runner or subprocess.run
    library = str(library_path.resolve())
    load_check = (
        "import ctypes, sys; "
        "library = ctypes.CDLL(sys.argv[1]); "
        "abi = library.flektor_loopback_host_abi_version; "
        "abi.restype = ctypes.c_uint32; "
        f"raise SystemExit(0 if abi() == {SUPPORT['abiVersion']} else 1)"
    )
    commands = (
        ("strip", ["strip", "-x", library]),
        ("sign", ["codesign", "--force", "--sign", "-", library]),
        ("verify", ["codesign", "--verify", "--strict", library]),
        ("load", [sys.executable, "-c", load_check, library]),
    )
    for step, command in commands:
        try:
            result = runner(
                command,
                cwd=ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
        except OSError:
            raise RuntimeError(f"Unable to {step} macOS bridge library") from None
        if result.returncode != 0:
            raise RuntimeError(f"Unable to {step} macOS bridge library")


def source_paths() -> dict[str, Path]:
    raw = os.environ.get("FLEKTOR_BRIDGE_LIBRARIES")
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("FLEKTOR_BRIDGE_LIBRARIES must map targets to file paths")
    sources: dict[str, Path] = {}
    for key, value in parsed.items():
        if not isinstance(value, str):
            raise ValueError("FLEKTOR_BRIDGE_LIBRARIES values must be file paths")
        target, separator, artifact_profile = key.partition("/")
        if (
            target not in TARGETS
            or (separator and artifact_profile != ARTIFACT_PROFILE)
            or target in sources
        ):
            raise ValueError("FLEKTOR_BRIDGE_LIBRARIES contains an unsupported or duplicate target")
        path = Path(value)
        sources[target] = (ROOT / path).resolve() if not path.is_absolute() else path
    return sources


def process_host_paths() -> dict[str, Path]:
    raw = os.environ.get("FLEKTOR_PROCESS_HOSTS")
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("FLEKTOR_PROCESS_HOSTS must map targets to executable paths")
    sources: dict[str, Path] = {}
    for key, value in parsed.items():
        target, separator, feature_set = key.partition("/")
        if (
            target not in TARGETS
            or (separator and feature_set != ARTIFACT_FEATURE_SET)
            or target in sources
            or not isinstance(value, str)
        ):
            raise ValueError("FLEKTOR_PROCESS_HOSTS contains an unsupported or duplicate target")
        path = Path(value)
        sources[target] = (ROOT / path).resolve() if not path.is_absolute() else path
    return sources


def build_current_target(
    target: str, source: Path, source_revision: str, feature_set: str = ARTIFACT_FEATURE_SET
) -> None:
    if feature_set != ARTIFACT_FEATURE_SET:
        raise ValueError(f"unsupported native artifact feature set {feature_set}")
    if os.environ.get("FLEKTOR_SKIP_NATIVE_BUILD") == "1":
        return
    build_environment = os.environ.copy()
    build_environment["FLEKTOR_SOURCE_REVISION"] = source_revision
    build_environment["CARGO_TARGET_DIR"] = str(native_cargo_target_root() / target / feature_set)
    extra_flags = ("-C", "target-feature=-crt-static") if target.endswith("-unknown-linux-musl") else ()
    apply_remapped_rustflags(build_environment, extra_flags)
    result = subprocess.run(
        [
            "cargo",
            "build",
            "-p",
            CARGO_PACKAGE,
            "--lib",
            "--no-default-features",
            "--features",
            feature_set,
            "--target",
            target,
            "--release",
            "--locked",
        ],
        cwd=ROOT,
        env=build_environment,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Unable to build the universal Core bridge library for {target}")
    if not source.is_file():
        raise FileNotFoundError(f"bridge library build did not produce {source}")
    if SUPPORT["processHost"]["profiles"]:
        host = source.parent / PROCESS_HOST_BY_TARGET[target]
        build_current_process_host(target, host, source_revision, feature_set)


def build_current_process_host(
    target: str, destination: Path, source_revision: str, feature_set: str = ARTIFACT_FEATURE_SET
) -> None:
    if os.environ.get("FLEKTOR_SKIP_NATIVE_BUILD") == "1":
        return
    build_environment = os.environ.copy()
    build_environment["FLEKTOR_SOURCE_REVISION"] = source_revision
    build_environment["CARGO_TARGET_DIR"] = str(native_cargo_target_root() / target / feature_set)
    extra_flags = ("-C", "target-feature=-crt-static") if target.endswith("-unknown-linux-musl") else ()
    apply_remapped_rustflags(build_environment, extra_flags)
    result = subprocess.run(
        [
            "cargo",
            "build",
            "-p",
            SUPPORT["processHost"]["cargoPackage"],
            "--bin",
            SUPPORT["processHost"]["cargoBin"],
            "--target",
            target,
            "--release",
            "--locked",
        ],
        cwd=ROOT,
        env=build_environment,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Unable to build the universal process Host for {target}")
    if not destination.is_file():
        raise FileNotFoundError(f"process Host build did not produce {destination}")
    if destination.stat().st_size > 2 * 1024 * 1024:
        raise RuntimeError("thin process Host launcher exceeds the 2 MiB package limit")


def compress_payload_files(files: tuple[tuple[Path, Path], ...]) -> None:
    for _, destination in files:
        destination.parent.mkdir(parents=True, exist_ok=True)
    command = ["node", str(PAYLOAD_COMPRESSOR)]
    for source, destination in files:
        command.extend((str(source), str(destination)))
    result = subprocess.run(command, cwd=ROOT, check=False)
    if result.returncode != 0:
        raise RuntimeError("Unable to create and verify the Brotli native payload")


def payload_descriptor(source: Path, compressed: Path, payload_root: Path) -> dict[str, Any]:
    source_bytes = source.read_bytes()
    compressed_bytes = compressed.read_bytes()
    return {
        "file": compressed.relative_to(payload_root).as_posix(),
        "bytes": len(compressed_bytes),
        "sha256": hashlib.sha256(compressed_bytes).hexdigest(),
        "uncompressedBytes": len(source_bytes),
        "uncompressedSha256": hashlib.sha256(source_bytes).hexdigest(),
    }


def metadata_descriptor(source: Path, destination: Path, payload_root: Path) -> dict[str, Any]:
    data = source.read_bytes()
    return {
        "file": destination.relative_to(payload_root).as_posix(),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def archive_asset(
    target: str,
    source: Path,
    revision: str,
    notices: str,
    process_host: Path | None = None,
) -> tuple[str, bytes, dict[str, Any], dict[str, Any]]:
    library_name = LIBRARY_BY_TARGET[target]
    library = source.read_bytes()
    library_digest = hashlib.sha256(library).hexdigest()
    process_host_name = PROCESS_HOST_BY_TARGET[target]
    if process_host is None or not process_host.is_file():
        raise FileNotFoundError(f"universal process Host executable is missing for {target}")
    process_host_bytes = process_host.read_bytes()
    if len(process_host_bytes) > 2 * 1024 * 1024:
        raise ValueError("thin process Host launcher exceeds the 2 MiB package limit")
    process_host_digest = hashlib.sha256(process_host_bytes).hexdigest()
    asset_name = f"flektor-native-host-{target}-{ARTIFACT_PROFILE}.zip"
    archive_path = ROOT / "target/sdk-host-assets" / asset_name
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    runtime_manifest = {
        "schemaVersion": BRIDGE_MANIFEST_SCHEMA_VERSION,
        "bridge": SUPPORT["bridge"],
        "sdkVersion": SDK_VERSION,
        "runtimeVersion": SDK_VERSION,
        "sourceRevision": revision,
        "contractVersion": SUPPORT["contractVersion"],
        "abiVersion": SUPPORT["abiVersion"],
        "abiMinor": SUPPORT["abiMinor"],
        "target": target,
        "profile": ARTIFACT_PROFILE,
        "artifactProfile": ARTIFACT_PROFILE,
        "capabilities": ARTIFACT_CAPABILITIES,
        "artifactCapabilities": ARTIFACT_CAPABILITIES,
        "library": library_name,
        "libraryBytes": len(library),
        "librarySha256": library_digest,
    }
    runtime_manifest.update(
        {
            "artifactProcessHost": process_host_name,
            "artifactProcessHostBytes": len(process_host_bytes),
            "artifactProcessHostSha256": process_host_digest,
            "artifactProcessHostProtocol": SUPPORT["processHost"]["protocol"],
            "artifactProcessHostVersion": SUPPORT["processHost"]["version"],
        }
    )
    provenance = {
        "repository": SUPPORT["repository"],
        "sourceRevision": revision,
        "target": target,
        "profile": ARTIFACT_PROFILE,
        "sdkVersion": SDK_VERSION,
        "abiVersion": SUPPORT["abiVersion"],
        "contractVersion": SUPPORT["contractVersion"],
    }
    bridge_manifest_bytes = json.dumps(runtime_manifest, indent=2, sort_keys=True).encode() + b"\n"
    provenance_bytes = json.dumps(provenance, indent=2, sort_keys=True).encode() + b"\n"
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    files = [
        (library_name, library),
        (process_host_name, process_host_bytes),
        ("bridge-manifest.json", bridge_manifest_bytes),
        ("provenance.json", provenance_bytes),
        ("THIRD-PARTY-NOTICES.txt", notices.encode()),
        ("LICENSE", license_text.encode()),
    ]
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, payload in files:
            info = zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100755 if name == process_host_name else 0o100644) << 16
            archive.writestr(info, payload, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
    payload_root = archive_path.parent
    target_payload = payload_root / "payload" / target
    target_payload.mkdir(parents=True, exist_ok=True)
    compressed_library = target_payload / f"{library_name}.br"
    compressed_process_host = target_payload / f"{process_host_name}.br"
    compress_payload_files(
        (
            (source, compressed_library),
            (process_host, compressed_process_host),
        )
    )
    bridge_manifest_path = target_payload / "bridge-manifest.json"
    provenance_path = target_payload / "provenance.json"
    bridge_manifest_path.write_bytes(bridge_manifest_bytes)
    provenance_path.write_bytes(provenance_bytes)
    payload_files = {
        "library": payload_descriptor(source, compressed_library, payload_root),
        "processHost": payload_descriptor(process_host, compressed_process_host, payload_root),
        "bridgeManifest": metadata_descriptor(
            bridge_manifest_path, bridge_manifest_path, payload_root
        ),
        "provenance": metadata_descriptor(provenance_path, provenance_path, payload_root),
    }
    payload = archive_path.read_bytes()
    asset = {
        "target": target,
        "artifactProfile": ARTIFACT_PROFILE,
        "asset": asset_name,
        "packagePath": f"native-host/{asset_name}",
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "sourceRevision": revision,
        "runtimeVersion": SDK_VERSION,
        "library": library_name,
        "libraryBytes": len(library),
        "librarySha256": library_digest,
        "artifactCapabilities": ARTIFACT_CAPABILITIES,
    }
    asset.update(
        {
            "artifactProcessHost": process_host_name,
            "artifactProcessHostBytes": len(process_host_bytes),
            "artifactProcessHostSha256": process_host_digest,
            "artifactProcessHostProtocol": SUPPORT["processHost"]["protocol"],
            "artifactProcessHostVersion": SUPPORT["processHost"]["version"],
        }
    )
    return asset_name, payload, asset, payload_files


def main() -> None:
    source_map = source_paths()
    process_host_map = process_host_paths()
    local_target = current_target()
    revision = os.environ.get("FLEKTOR_SOURCE_REVISION") or subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    if not 7 <= len(revision) <= 64 or any(character not in "0123456789abcdef" for character in revision):
        raise ValueError("FLEKTOR_SOURCE_REVISION must be a hexadecimal source revision")

    sources: dict[str, Path] = {}
    process_hosts: dict[str, Path] = {}
    for target in TARGETS:
        filename = LIBRARY_BY_TARGET[target]
        candidate = source_map.get(target)
        local_build = (
            native_cargo_target_root() / target / ARTIFACT_FEATURE_SET / target / "release" / filename
        )
        if candidate is None:
            artifact = ROOT / "target/native-host-artifacts" / f"native-host-{target}-{ARTIFACT_PROFILE}" / filename
            quality_artifact = (
                ROOT
                / "target/native-host-artifacts"
                / ARTIFACT_PROFILE
                / target
                / "release"
                / filename
            )
            candidate = (
                artifact
                if artifact.is_file()
                else quality_artifact
                if quality_artifact.is_file()
                else local_build
            )
        force_local_build = os.environ.get("FLEKTOR_FORCE_NATIVE_BUILD") == "1"
        build_local_target = target == local_target and (
            target not in source_map or force_local_build
        )
        if os.environ.get("FLEKTOR_SKIP_NATIVE_BUILD") == "1" and not local_build.is_file():
            # No build can produce the local library, so a downloaded artifact is the only source.
            build_local_target = False
        if build_local_target:
            candidate = local_build
            # Cargo rebuilds the bridge when FLEKTOR_SOURCE_REVISION changes. Always invoke it
            # for a local source build so the archive cannot claim a revision embedded by an
            # older cached library.
            build_current_target(target, candidate, revision)
        if candidate.is_file():
            if target.endswith("-apple-darwin"):
                if platform.system() == "Darwin":
                    postprocess_darwin_library(candidate)
                elif os.environ.get("FLEKTOR_DARWIN_ARTIFACT_PREPARED") != "1":
                    raise RuntimeError(
                        "macOS bridge library must be postprocessed on a macOS builder"
                    )
            sources[target] = candidate

        process_candidate = process_host_map.get(target)
        if process_candidate is None and build_local_target:
            host_name = PROCESS_HOST_BY_TARGET[target]
            process_candidate = (
                native_cargo_target_root()
                / target
                / ARTIFACT_FEATURE_SET
                / target
                / "release"
                / host_name
            )
            if not process_candidate.is_file():
                build_current_process_host(target, process_candidate, revision)
        elif process_candidate is None:
            host_name = PROCESS_HOST_BY_TARGET[target]
            candidates = [
                ROOT / "target/native-process-host-artifacts" / f"native-process-host-{target}-{ARTIFACT_PROFILE}" / host_name,
                ROOT / "target/native-host-artifacts" / ARTIFACT_PROFILE / target / "release" / host_name,
                native_cargo_target_root() / target / ARTIFACT_FEATURE_SET / target / "release" / host_name,
            ]
            process_candidate = next((path for path in candidates if path.is_file()), candidates[-1])
            if target == local_target and not process_candidate.is_file():
                build_current_process_host(target, process_candidate, revision)
        if process_candidate.is_file():
            process_hosts[target] = process_candidate
            if (
                build_local_target
                and target in sources
                and os.environ.get("FLEKTOR_SKIP_NATIVE_BUILD") != "1"
            ):
                write_local_build_record(target, revision, sources[target], process_candidate)

    missing_process_hosts = [target for target in sources if target not in process_hosts]
    if missing_process_hosts:
        raise RuntimeError(
            f"Missing process Host executables: {', '.join(missing_process_hosts)}"
        )

    missing = [target for target in TARGETS if target not in sources]
    if os.environ.get("FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES") == "1" and missing:
        raise RuntimeError(f"Missing native bridge libraries: {', '.join(missing)}")
    if not sources:
        raise RuntimeError("No native bridge assets are available for SDK packaging")

    wasm_root = ROOT / "sdk/typescript/packages/sdk/dist/wasm"
    wasm_files = sorted(path for path in wasm_root.rglob("*.wasm") if path.is_file())
    for target, source in sources.items():
        verify_native_build_record(
            target,
            source,
            process_hosts[target],
            revision,
            wasm_files,
        )

    central = ROOT / "target/sdk-host-assets"
    shutil.rmtree(central, ignore_errors=True)
    central.mkdir(parents=True, exist_ok=True)
    notices_dir = ROOT / "target/native-notices"
    release_entries: list[dict[str, Any]] = []
    sdk_entries: list[dict[str, Any]] = []
    for target in TARGETS:
        source = sources.get(target)
        if source is None:
            continue
        notices_path = notices_dir / target / "THIRD-PARTY-NOTICES.txt"
        notices = notices_path.read_text(encoding="utf-8") if notices_path.is_file() else "See the Flektor release third-party notices.\n"
        asset_name, payload, artifact_entry, payload_files = archive_asset(
            target,
            source,
            revision,
            notices,
            process_hosts.get(target),
        )
        (central / asset_name).write_bytes(payload)
        for profile in PROFILES:
            entry = {
                **artifact_entry,
                "profile": profile,
                "capabilities": PROFILE_CAPABILITIES[profile],
            }
            if profile in SUPPORT["processHost"]["profiles"]:
                entry.update(
                    {
                        "processHost": artifact_entry["artifactProcessHost"],
                        "processHostBytes": artifact_entry["artifactProcessHostBytes"],
                        "processHostSha256": artifact_entry["artifactProcessHostSha256"],
                        "processHostProtocol": artifact_entry["artifactProcessHostProtocol"],
                        "processHostVersion": artifact_entry["artifactProcessHostVersion"],
                    }
                )
            release_entries.append(entry)
            sdk_artifact_entry = {
                key: value
                for key, value in artifact_entry.items()
                if key not in {"asset", "packagePath", "bytes", "sha256"}
            }
            sdk_entry = {
                **sdk_artifact_entry,
                "payload": payload_files,
                "profile": profile,
                "capabilities": PROFILE_CAPABILITIES[profile],
            }
            if profile in SUPPORT["processHost"]["profiles"]:
                sdk_entry.update(
                    {
                        "processHost": artifact_entry["artifactProcessHost"],
                        "processHostBytes": artifact_entry["artifactProcessHostBytes"],
                        "processHostSha256": artifact_entry["artifactProcessHostSha256"],
                        "processHostProtocol": artifact_entry["artifactProcessHostProtocol"],
                        "processHostVersion": artifact_entry["artifactProcessHostVersion"],
                    }
                )
            sdk_entries.append(sdk_entry)

    release_manifest = {
        "schemaVersion": BRIDGE_MANIFEST_SCHEMA_VERSION,
        "bridge": SUPPORT["bridge"],
        "sdkVersion": SDK_VERSION,
        "compatibleSdkMajor": int(SDK_VERSION.split(".", 1)[0]),
        "contractVersion": SUPPORT["contractVersion"],
        "abiVersion": SUPPORT["abiVersion"],
        "abiMinor": SUPPORT["abiMinor"],
        "supportedTargets": [target for target in TARGETS if target in sources],
        "profiles": list(PROFILES),
        "entries": release_entries,
    }
    manifest = {
        **release_manifest,
        "schemaVersion": SDK_MANIFEST_SCHEMA_VERSION,
        "entries": sdk_entries,
    }
    manifest_path = central / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    for target, package_name in PACKAGE_BY_TARGET.items():
        package_directory = ROOT / "sdk/typescript/packages" / package_name.split("/", 1)[1]
        runtime_directory = package_directory / "runtime"
        shutil.rmtree(runtime_directory, ignore_errors=True)
        target_entries = [entry for entry in sdk_entries if entry["target"] == target]
        if not target_entries:
            continue
        runtime_directory.mkdir(parents=True, exist_ok=True)
        staged_target_entries = []
        for entry in target_entries:
            staged_payload = {}
            for key, descriptor in entry["payload"].items():
                filename = Path(descriptor["file"]).name
                staged_path = f"payload/{filename}"
                source_payload = central / descriptor["file"]
                destination_payload = runtime_directory / staged_path
                destination_payload.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source_payload, destination_payload)
                staged_payload[key] = {**descriptor, "file": staged_path}
            staged_target_entries.append({**entry, "payload": staged_payload})
        target_manifest = {
            **manifest,
            "supportedTargets": [target],
            "entries": staged_target_entries,
        }
        (runtime_directory / "manifest.json").write_text(
            json.dumps(target_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        notices_path = notices_dir / target / "THIRD-PARTY-NOTICES.txt"
        notices = notices_path.read_text(encoding="utf-8") if notices_path.is_file() else "See the Flektor release third-party notices.\n"
        (package_directory / "LICENSE").write_text(license_text, encoding="utf-8")
        (package_directory / "THIRD-PARTY-NOTICES.txt").write_text(notices, encoding="utf-8")
    sdk_dist = ROOT / "sdk/typescript/packages/sdk/dist"
    embedded_assets = sdk_dist / "native-host"
    shutil.rmtree(embedded_assets, ignore_errors=True)
    stage_sdk_manifest(manifest_path, sdk_dist)
    if os.environ.get("FLEKTOR_RELEASE_TAG"):
        release_assets = ROOT / "target/release-artifacts/native"
        release_assets.mkdir(parents=True, exist_ok=True)
        for asset_path in central.glob("flektor-native-host-*.zip"):
            shutil.copyfile(asset_path, release_assets / asset_path.name)
        release_tag = os.environ["FLEKTOR_RELEASE_TAG"]
        tagged_release_manifest = {
            **release_manifest,
            "entries": [
                {
                    **entry,
                    "url": (
                        f"https://github.com/{SUPPORT['repository']}/releases/download/"
                        f"{release_tag}/{entry['asset']}"
                    ),
                }
                for entry in release_entries
            ],
        }
        (release_assets / "native-host-manifest.json").write_text(
            json.dumps(tagged_release_manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    print(
        f"Packaged {len(sdk_entries)} logical profile entries over "
        f"{len({entry['asset'] for entry in release_entries})} universal archives for {len(sources)} targets"
    )


if __name__ == "__main__":
    main()
