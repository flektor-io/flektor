#!/usr/bin/env python3
"""Check the publishable Rust package owners."""

from __future__ import annotations

import argparse
import json
import re
import shutil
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
    "flektor-connector-http": "connectors/http/Cargo.toml",
    "flektor-connector-s3": "connectors/s3/Cargo.toml",
    "flektor-connector-decision-table": "connectors/decision-table/Cargo.toml",
    "flektor-infrastructure-identity-oidc": "infrastructure/identity/oidc/Cargo.toml",
    "flektor-connector-http-provider": "connectors/http/provider/Cargo.toml",
    "flektor-connector-s3-provider": "connectors/s3/provider/Cargo.toml",
    "flektor-cli": "apps/cli/Cargo.toml",
}
SDK_OWNER_DEPENDENCIES = {
    "flektor-contracts",
    "flektor-core",
    "flektor-host",
    "flektor-plugin-sdk",
    "flektor-runtime",
}

DEVELOPMENT_TABLE = re.compile(
    r"(?ms)^\[(?:target\.[^\n]*\.)?dev-dependencies(?:\.[^\]\n]+)?\]\n.*?(?=^\[|\Z)"
)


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


def stage_workspace(destination: Path) -> None:
    """Copy the checkout with the published packages as its only members.

    The private packages, the vendored client, and the development dependencies would otherwise
    constrain the minimum versions, although a consumer of the published packages never sees them.
    """
    tracked = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout
    for name in filter(None, tracked.split("\0")):
        source = ROOT / name
        if source.is_file():
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)

    directories = [str(Path(manifest).parent.as_posix()) for manifest in PUBLIC_PACKAGES.values()]
    manifest = destination / "Cargo.toml"
    text, replaced = re.subn(
        r"(?ms)^members = \[.*?^\]",
        f"members = {json.dumps(directories)}",
        manifest.read_text(encoding="utf-8"),
        count=1,
    )
    if replaced != 1:
        raise ValueError("the workspace manifest has no member list")
    manifest.write_text(text, encoding="utf-8")
    for directory in directories:
        manifest = destination / directory / "Cargo.toml"
        text = manifest.read_text(encoding="utf-8")
        manifest.write_text(DEVELOPMENT_TABLE.sub("", text), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stage",
        type=Path,
        metavar="DIRECTORY",
        help="copy a workspace that contains only the published packages",
    )
    arguments = parser.parse_args()
    if arguments.stage is not None:
        stage_workspace(arguments.stage)
        return 0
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
    print("The reviewed Rust packages are the only publishable workspace packages.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
