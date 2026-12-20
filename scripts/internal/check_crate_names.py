#!/usr/bin/env python3
"""Validate target crate names and manifest coverage for workspace packages."""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PREFIXES = {
    "apps": "app",
    "connectors": "connector",
    "extensions": "extension",
    "infrastructure": "infrastructure",
    "plugins": "plugin",
    "services": "service",
}


@dataclass(frozen=True)
class CrateName:
    manifest: str
    path: str
    name: str


class CrateNameCatalog:
    """Represent the intended manifest-to-route naming map."""

    def __init__(self, root: Path, entries: dict[str, dict[str, str]]) -> None:
        self.root = root
        self.entries = {
            manifest: CrateName(manifest, item["path"], item["name"])
            for manifest, item in entries.items()
        }

    @staticmethod
    def target_name(path: str) -> str:
        parts = path.strip("/").split("/")
        if parts == ["sdk", "rust"]:
            return "flektor-sdk"
        if parts == ["apps", "console"]:
            return "flektor-console"
        if parts == ["apps", "tests", "cluster-tests"]:
            return "flektor-app-benchmarks-cluster-tests"
        if parts == ["apps", "tests", "runtime-loom-tests"]:
            return "flektor-app-benchmarks-runtime-loom-tests"
        if parts == ["scripts", "operation-catalog"]:
            return "flektor-operation-catalog-exporter"
        if parts == ["plugins", "api"]:
            return "flektor-plugin-sdk"
        if parts == ["engine", "host-api"]:
            return "flektor-contracts"
        if parts == ["hosting"]:
            return "flektor-host"
        if parts[0] == "engine":
            return "flektor-" + "-".join(parts[1:])
        prefix = PREFIXES.get(parts[0], parts[0])
        return "flektor-" + "-".join([prefix, *parts[1:]])

    @classmethod
    def load(cls, root: Path = REPOSITORY_ROOT) -> CrateNameCatalog:
        config = root / "architecture" / "crate-names.toml"
        with config.open("rb") as source:
            return cls(root, tomllib.load(source).get("packages", {}))

    def check(self, packages: list[dict]) -> list[str]:
        actual: dict[str, str] = {}
        errors: list[str] = []
        for package in packages:
            manifest = Path(package["manifest_path"]).resolve().relative_to(self.root.resolve())
            if "vendor" in manifest.parts:
                continue
            relative = manifest.as_posix()
            actual[relative] = package["name"]
            if relative not in self.entries:
                errors.append(f"workspace manifest has no target crate mapping: {relative}")
        for missing in sorted(set(self.entries) - set(actual)):
            errors.append(f"crate mapping does not match a workspace manifest: {missing}")
        names: dict[str, str] = {}
        routes: dict[str, str] = {}
        for manifest, entry in sorted(self.entries.items()):
            expected = self.target_name(entry.path)
            if entry.name != expected:
                errors.append(
                    f"{manifest}: target route {entry.path} requires crate name {expected}, "
                    f"found {entry.name}"
                )
            if previous := names.get(entry.name):
                errors.append(f"duplicate target crate name {entry.name}: {previous}, {manifest}")
            names[entry.name] = manifest
            if previous := routes.get(entry.path):
                errors.append(f"duplicate target crate route {entry.path}: {previous}, {manifest}")
            routes[entry.path] = manifest
        return errors

    @staticmethod
    def workspace_packages(root: Path = REPOSITORY_ROOT) -> list[dict]:
        result = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        metadata = json.loads(result.stdout)
        workspace_members = set(metadata["workspace_members"])
        return [package for package in metadata["packages"] if package["id"] in workspace_members]


def main() -> int:
    try:
        catalog = CrateNameCatalog.load()
        errors = catalog.check(CrateNameCatalog.workspace_packages())
    except (OSError, tomllib.TOMLDecodeError, subprocess.CalledProcessError) as error:
        print(f"crate name check failed: {error}", file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(f"architecture: {error}", file=sys.stderr)
        return 1
    print("Workspace crate naming map passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
