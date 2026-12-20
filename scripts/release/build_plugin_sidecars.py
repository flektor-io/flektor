#!/usr/bin/env python3
"""Build and stage every native plugin package for one target."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CATALOG_PATH = REPOSITORY_ROOT / "plugins/manager/publication-catalog.json"


class PluginBuildError(ValueError):
    """Raised when the release catalog cannot produce a target build plan."""


def packages_for_target(catalog: dict[str, Any], target: str) -> list[dict[str, Any]]:
    targets = {item["triple"]: item for item in catalog.get("targets", [])}
    target_spec = targets.get(target)
    if target_spec is None:
        raise PluginBuildError(f"plugin target is not declared in the publication catalog: {target}")

    packages = []
    package_ids: set[str] = set()
    for package in catalog.get("packages", []):
        for variant in package.get("variants", []):
            if variant.get("lane") != "native":
                raise PluginBuildError("the release matrix requires a native build for every declared target")
            if target not in variant.get("targets", []):
                continue
            package_id = package["packageId"]
            if package_id in package_ids:
                raise PluginBuildError(f"plugin target has duplicate package variants: {package_id}/{target}")
            package_ids.add(package_id)
            packages.append({
                "packageId": package_id,
                "packageType": package["type"],
                "cargoPackage": package["cargoPackage"],
                "binaryName": package["binaryName"],
                "buildFeatures": package.get("buildFeatures", []),
                "target": target,
                "suffix": target_spec.get("executableSuffix", ""),
            })
    if not packages:
        raise PluginBuildError(f"plugin publication catalog has no packages for target: {target}")
    return packages


def cargo_commands(package: dict[str, Any]) -> list[list[str]]:
    cargo = ["cargo", "+1.100.1"]
    features = package.get("buildFeatures", [])
    feature_args = ["--features", ",".join(features)] if features else []
    target = package["target"]
    cargo_package = package["cargoPackage"]
    binary_name = package["binaryName"]

    if package["packageType"] == "runner":
        checks = [[
            *cargo, "check", "--package", cargo_package, "--bin", binary_name,
            *feature_args, "--target", target, "--locked",
        ]]
    else:
        checks = [[
            *cargo, "test", "--package", cargo_package, "--lib", *feature_args,
            "--target", target, "--locked", "--", "--test-threads=1",
        ]]
    return [
        *checks,
        [
            *cargo, "build", "--package", cargo_package, "--bin", binary_name,
            *feature_args, "--target", target, "--release", "--locked",
        ],
    ]


def build_target(target: str) -> int:
    catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    packages = packages_for_target(catalog, target)
    for package in packages:
        for command in cargo_commands(package):
            print("$ " + " ".join(command), flush=True)
            subprocess.run(command, cwd=REPOSITORY_ROOT, check=True)

        binary = REPOSITORY_ROOT / "target" / target / "release" / (
            package["binaryName"] + package["suffix"]
        )
        if not binary.is_file() or binary.stat().st_size == 0:
            raise PluginBuildError(f"plugin release binary was not produced: {binary}")
        output = REPOSITORY_ROOT / "dist/plugin-builds" / package["packageId"] / target
        output.mkdir(parents=True, exist_ok=True)
        (output / "binary").write_bytes(binary.read_bytes())
        if package["packageType"] != "runner":
            result = subprocess.run(
                [str(binary), "--flektor-package-metadata"],
                cwd=REPOSITORY_ROOT,
                check=True,
                capture_output=True,
                text=True,
            )
            metadata = output / "package-metadata.json"
            metadata.write_text(result.stdout, encoding="utf-8")
            if not result.stdout.strip():
                raise PluginBuildError(f"plugin metadata command returned an empty document: {package['packageId']}")
        print(f"staged {package['packageId']} for {target}", flush=True)
    return len(packages)


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: build_plugin_sidecars.py TARGET", file=sys.stderr)
        return 2
    try:
        count = build_target(sys.argv[1])
    except (OSError, json.JSONDecodeError, KeyError, PluginBuildError, subprocess.CalledProcessError) as error:
        print(f"build_plugin_sidecars: {error}", file=sys.stderr)
        return 1
    print(f"built and staged {count} plugin packages for {sys.argv[1]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
