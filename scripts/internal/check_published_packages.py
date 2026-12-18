#!/usr/bin/env python3
"""Check the six independently publishable Rust package owners."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
PUBLIC_PACKAGES = {
    "flektor-contracts": "engine/host-api/Cargo.toml",
    "flektor-core": "engine/core/Cargo.toml",
    "flektor-runtime": "engine/runtime/Cargo.toml",
    "flektor-host": "hosting/Cargo.toml",
    "flektor-plugin-sdk": "plugins/api/Cargo.toml",
    "flektor-sdk": "sdk/rust/Cargo.toml",
}
SDK_OWNER_DEPENDENCIES = {
    "flektor-contracts",
    "flektor-core",
    "flektor-host",
    "flektor-plugin-sdk",
    "flektor-runtime",
}


def package_errors(metadata: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    packages = metadata.get("packages", [])
    by_name = {package.get("name"): package for package in packages}
    actual_public = {
        package["name"] for package in packages if package.get("publish") is None
    }
    expected_public = set(PUBLIC_PACKAGES)
    if actual_public != expected_public:
        missing = sorted(expected_public - actual_public)
        unexpected = sorted(actual_public - expected_public)
        if missing:
            errors.append("public package owners are not publishable: " + ", ".join(missing))
        if unexpected:
            errors.append("unexpected publishable workspace packages: " + ", ".join(unexpected))

    for name, manifest in PUBLIC_PACKAGES.items():
        package = by_name.get(name)
        if package is None:
            errors.append(f"public package owner is missing: {name}")
            continue
        expected_manifest = (ROOT / manifest).resolve()
        actual_manifest = Path(package.get("manifest_path", "")).resolve()
        if actual_manifest != expected_manifest:
            errors.append(f"{name} is not owned by {manifest}")
        if package.get("license") != "MIT":
            errors.append(f"{name} does not declare MIT")

    sdk = by_name.get("flektor-sdk")
    if sdk is not None:
        direct_owners = {
            dependency.get("name")
            for dependency in sdk.get("dependencies", [])
            if dependency.get("path") is not None
        }
        unexpected = sorted(direct_owners - SDK_OWNER_DEPENDENCIES)
        missing = sorted(SDK_OWNER_DEPENDENCIES - direct_owners)
        if unexpected:
            errors.append("SDK depends on private workspace packages: " + ", ".join(unexpected))
        if missing:
            errors.append("SDK is missing direct owner dependencies: " + ", ".join(missing))

    return errors


def main() -> int:
    result = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        print(f"published package metadata failed: {result.stderr.strip()}", file=sys.stderr)
        return result.returncode
    try:
        errors = package_errors(json.loads(result.stdout))
    except (json.JSONDecodeError, TypeError, KeyError) as error:
        print(f"published package metadata is invalid: {error}", file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(f"published package check: {error}", file=sys.stderr)
        return 1
    print("The six Rust owner packages are the only publishable workspace packages.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
