#!/usr/bin/env python3
"""Build native bridge profile assets and SDK manifests for embedded archives."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import subprocess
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
CARGO_PACKAGE = SUPPORT["library"]["cargoPackage"]
LIBRARY_BY_TARGET = {row["triple"]: row["library"] for row in SUPPORT["targets"]}
PROCESS_HOST_BY_TARGET = {row["triple"]: row["processHost"] for row in SUPPORT["targets"]}
PACKAGE_BY_TARGET = {
    row["triple"]: row["npmPackage"]
    for row in SUPPORT["targets"]
    if row.get("release", True)
}
PROFILE_CAPABILITIES = SUPPORT["profileCapabilities"]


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
    build_environment["CARGO_TARGET_DIR"] = str(ROOT / "target/native-host-build" / target / feature_set)
    if target.endswith("-unknown-linux-musl"):
        build_environment["RUSTFLAGS"] = (
            f"{build_environment.get('RUSTFLAGS', '')} -C target-feature=-crt-static"
        ).strip()
    if target.endswith("-apple-darwin"):
        build_environment["CARGO_PROFILE_RELEASE_STRIP"] = "none"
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
    build_environment["CARGO_TARGET_DIR"] = str(ROOT / "target/native-host-build" / target / feature_set)
    if target.endswith("-unknown-linux-musl"):
        build_environment["RUSTFLAGS"] = (
            f"{build_environment.get('RUSTFLAGS', '')} -C target-feature=-crt-static"
        ).strip()
    result = subprocess.run(
        [
            "cargo",
            "build",
            "-p",
            SUPPORT["processHost"]["cargoPackage"],
            "--no-default-features",
            "--features",
            feature_set,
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


def archive_asset(
    target: str,
    source: Path,
    revision: str,
    notices: str,
    process_host: Path | None = None,
) -> tuple[str, bytes, dict[str, Any]]:
    library_name = LIBRARY_BY_TARGET[target]
    library = source.read_bytes()
    library_digest = hashlib.sha256(library).hexdigest()
    process_host_name = PROCESS_HOST_BY_TARGET[target]
    if process_host is None or not process_host.is_file():
        raise FileNotFoundError(f"universal process Host executable is missing for {target}")
    process_host_bytes = process_host.read_bytes()
    process_host_digest = hashlib.sha256(process_host_bytes).hexdigest()
    asset_name = f"flektor-native-host-{target}-{ARTIFACT_PROFILE}.zip"
    archive_path = ROOT / "target/sdk-host-assets" / asset_name
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    runtime_manifest = {
        "schemaVersion": SUPPORT["schemaVersion"],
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
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    files = [
        (library_name, library),
        (process_host_name, process_host_bytes),
        ("bridge-manifest.json", json.dumps(runtime_manifest, indent=2, sort_keys=True).encode() + b"\n"),
        ("provenance.json", json.dumps(provenance, indent=2, sort_keys=True).encode() + b"\n"),
        ("THIRD-PARTY-NOTICES.txt", notices.encode()),
        ("LICENSE", license_text.encode()),
    ]
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, payload in files:
            info = zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100755 if name == process_host_name else 0o100644) << 16
            archive.writestr(info, payload, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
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
    return asset_name, payload, asset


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
            local_build = ROOT / "target/native-host-build" / target / ARTIFACT_FEATURE_SET / target / "release" / filename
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
        if build_local_target:
            candidate = (
                ROOT
                / "target/native-host-build"
                / target
                / ARTIFACT_FEATURE_SET
                / target
                / "release"
                / filename
            )
            # Cargo rebuilds the bridge when FLEKTOR_SOURCE_REVISION changes. Always invoke it
            # for a local source build so the archive cannot claim a revision embedded by an
            # older cached library.
            build_current_target(target, candidate, revision)
        if candidate.is_file():
            sources[target] = candidate

        process_candidate = process_host_map.get(target)
        if process_candidate is None and build_local_target:
            host_name = PROCESS_HOST_BY_TARGET[target]
            process_candidate = (
                ROOT
                / "target/native-host-build"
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
                ROOT / "target/native-host-build" / target / ARTIFACT_FEATURE_SET / target / "release" / host_name,
            ]
            process_candidate = next((path for path in candidates if path.is_file()), candidates[-1])
            if target == local_target and not process_candidate.is_file():
                build_current_process_host(target, process_candidate, revision)
        if process_candidate.is_file():
            process_hosts[target] = process_candidate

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

    central = ROOT / "target/sdk-host-assets"
    shutil.rmtree(central, ignore_errors=True)
    central.mkdir(parents=True, exist_ok=True)
    notices_dir = ROOT / "target/native-notices"
    entries: list[dict[str, Any]] = []
    for target in TARGETS:
        source = sources.get(target)
        if source is None:
            continue
        notices_path = notices_dir / target / "THIRD-PARTY-NOTICES.txt"
        notices = notices_path.read_text(encoding="utf-8") if notices_path.is_file() else "See the Flektor release third-party notices.\n"
        asset_name, payload, artifact_entry = archive_asset(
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
            entries.append(entry)

    manifest = {
        "schemaVersion": SUPPORT["schemaVersion"],
        "bridge": SUPPORT["bridge"],
        "sdkVersion": SDK_VERSION,
        "compatibleSdkMajor": int(SDK_VERSION.split(".", 1)[0]),
        "contractVersion": SUPPORT["contractVersion"],
        "abiVersion": SUPPORT["abiVersion"],
        "abiMinor": SUPPORT["abiMinor"],
        "supportedTargets": [target for target in TARGETS if target in sources],
        "profiles": list(PROFILES),
        "entries": entries,
    }
    manifest_path = central / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    for target, package_name in PACKAGE_BY_TARGET.items():
        package_directory = ROOT / "sdk/typescript/packages" / package_name.split("/", 1)[1]
        runtime_directory = package_directory / "runtime"
        shutil.rmtree(runtime_directory, ignore_errors=True)
        target_entries = [entry for entry in entries if entry["target"] == target]
        if not target_entries:
            continue
        runtime_directory.mkdir(parents=True, exist_ok=True)
        target_entries = [
            {**entry, "packagePath": f"runtime/{entry['asset']}"}
            for entry in target_entries
        ]
        target_manifest = {**manifest, "supportedTargets": [target], "entries": target_entries}
        (runtime_directory / "manifest.json").write_text(
            json.dumps(target_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        for asset_name in {entry["asset"] for entry in target_entries}:
            shutil.copyfile(central / asset_name, runtime_directory / asset_name)
        notices_path = notices_dir / target / "THIRD-PARTY-NOTICES.txt"
        notices = notices_path.read_text(encoding="utf-8") if notices_path.is_file() else "See the Flektor release third-party notices.\n"
        (package_directory / "LICENSE").write_text(license_text, encoding="utf-8")
        (package_directory / "THIRD-PARTY-NOTICES.txt").write_text(notices, encoding="utf-8")
    sdk_dist = ROOT / "sdk/typescript/packages/sdk/dist"
    embedded_assets = sdk_dist / "native-host"
    shutil.rmtree(embedded_assets, ignore_errors=True)
    embedded_assets.mkdir(parents=True, exist_ok=True)
    for asset_name in {entry["asset"] for entry in entries}:
        shutil.copyfile(central / asset_name, embedded_assets / asset_name)
    manifest_destination = sdk_dist / "bin"
    shutil.rmtree(manifest_destination, ignore_errors=True)
    manifest_destination.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(manifest_path, manifest_destination / "manifest.json")
    if os.environ.get("FLEKTOR_RELEASE_TAG"):
        release_assets = ROOT / "target/release-artifacts/native"
        release_assets.mkdir(parents=True, exist_ok=True)
        for asset_path in central.glob("flektor-native-host-*.zip"):
            shutil.copyfile(asset_path, release_assets / asset_path.name)
        release_tag = os.environ["FLEKTOR_RELEASE_TAG"]
        release_manifest = {
            **manifest,
            "entries": [
                {
                    **entry,
                    "url": (
                        f"https://github.com/{SUPPORT['repository']}/releases/download/"
                        f"{release_tag}/{entry['asset']}"
                    ),
                }
                for entry in entries
            ],
        }
        (release_assets / "native-host-manifest.json").write_text(
            json.dumps(release_manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    print(
        f"Packaged {len(entries)} logical profile entries over "
        f"{len({entry['asset'] for entry in entries})} universal archives for {len(sources)} targets"
    )


if __name__ == "__main__":
    main()
