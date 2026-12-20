#!/usr/bin/env python3
"""Build the current TypeScript SDK and Linux runtime asset for this image."""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[4]
EXAMPLE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from quickstarts.artifacts import ArtifactBuilder


class DeploymentArtifactBuilder(ArtifactBuilder):
    def _build_native_host_assets(self) -> None:
        super()._build_native_host_assets()
        # The SDK package build invokes the native packager again; the first pass already rebuilt
        # the selected host target and its source revision must not trigger a duplicate compile.
        os.environ["FLEKTOR_FORCE_NATIVE_BUILD"] = "0"


def detected_target() -> str:
    architecture = platform.machine().lower()
    if architecture in {"x86_64", "amd64"}:
        architecture = "x86_64"
    elif architecture in {"aarch64", "arm64"}:
        architecture = "aarch64"
    else:
        raise RuntimeError("the container example supports Linux x86_64 and aarch64")
    if platform.system() != "Linux" or platform.libc_ver()[0].lower() not in {"glibc", "gnu libc"}:
        raise RuntimeError("prepare the image artifacts on Linux with glibc")
    return f"{architecture}-unknown-linux-gnu"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", help="Linux GNU target; defaults to the current host")
    arguments = parser.parse_args()
    target = arguments.target or detected_target()
    if target != detected_target():
        raise RuntimeError("build this image on a Linux host matching its target architecture")

    os.environ.setdefault("CARGO_BUILD_JOBS", "1")
    os.environ.setdefault("CARGO_INCREMENTAL", "0")
    os.environ.setdefault("RAYON_NUM_THREADS", "1")
    os.environ["FLEKTOR_FORCE_NATIVE_BUILD"] = "1"

    output = ROOT / "target/deployment-example/artifacts"
    artifacts = DeploymentArtifactBuilder(ROOT, output).build(("typescript",))
    sdk_archive = artifacts.for_language("typescript")
    runtime_archive = ROOT / "target/sdk-host-assets" / f"flektor-native-host-{target}-service.zip"
    if not runtime_archive.is_file():
        raise FileNotFoundError(f"missing staged service runtime for {target}: {runtime_archive}")

    build_directory = EXAMPLE / ".build"
    runtime_directory = build_directory / "runtime-assets"
    runtime_directory.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(sdk_archive, build_directory / "flektor-sdk.tgz")
    for old_asset in runtime_directory.glob("flektor-native-host-*.zip"):
        old_asset.unlink()
    shutil.copyfile(runtime_archive, runtime_directory / runtime_archive.name)
    print(f"Prepared SDK package and {target} service asset under {build_directory}")


if __name__ == "__main__":
    main()
