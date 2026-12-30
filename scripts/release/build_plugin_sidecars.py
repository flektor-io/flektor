#!/usr/bin/env python3
"""Build and stage every native plugin package for one target."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CGROUP_TEST_PACKAGES = frozenset({"flektor-connector-shell-provider"})
ONLY_PRIVILEGED_TESTS = "--only-privileged-tests"
WITHOUT_PRIVILEGED_TESTS = "--without-privileged-tests"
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


def packages_for_part(packages: list[dict[str, Any]], part: str) -> list[dict[str, Any]]:
    index, separator, count = part.partition("/")
    if not separator or not index.isdecimal() or not count.isdecimal():
        raise PluginBuildError(f"plugin build part must be INDEX/COUNT: {part}")
    position, total = int(index), int(count)
    if not 1 <= position <= total <= len(packages):
        raise PluginBuildError(f"plugin build part is out of range: {part}")
    size, extra = divmod(len(packages), total)
    start = (position - 1) * size + min(position - 1, extra)
    return packages[start:start + size + (position <= extra)]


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


def needs_delegated_cgroups(package: dict[str, Any]) -> bool:
    return package["cargoPackage"] in CGROUP_TEST_PACKAGES


def privileged_test_commands(packages: list[dict[str, Any]]) -> list[list[str]]:
    return [cargo_commands(package)[0] for package in packages if needs_delegated_cgroups(package)]


def unprivileged_commands(package: dict[str, Any]) -> list[list[str]]:
    commands = cargo_commands(package)
    return commands[1:] if needs_delegated_cgroups(package) else commands


def run(command: list[str]) -> None:
    print("$ " + " ".join(command), flush=True)
    subprocess.run(command, cwd=REPOSITORY_ROOT, check=True)


def build_target(target: str, mode: str | None = None, part: str = "1/1") -> int:
    catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    packages = packages_for_part(packages_for_target(catalog, target), part)
    if mode == ONLY_PRIVILEGED_TESTS:
        commands = privileged_test_commands(packages)
        for command in commands:
            run(command)
        return len(commands)
    for package in packages:
        for command in cargo_commands(package) if mode is None else unprivileged_commands(package):
            run(command)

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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target")
    parser.add_argument("--part", default="1/1", metavar="INDEX/COUNT")
    modes = parser.add_mutually_exclusive_group()
    for option in (ONLY_PRIVILEGED_TESTS, WITHOUT_PRIVILEGED_TESTS):
        modes.add_argument(option, action="store_const", const=option, dest="mode")
    arguments = parser.parse_args()
    try:
        count = build_target(arguments.target, arguments.mode, arguments.part)
    except (OSError, json.JSONDecodeError, KeyError, PluginBuildError, subprocess.CalledProcessError) as error:
        print(f"build_plugin_sidecars: {error}", file=sys.stderr)
        return 1
    done = "ran privileged tests of" if arguments.mode == ONLY_PRIVILEGED_TESTS else "built and staged"
    print(f"{done} {count} plugin packages for {arguments.target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
