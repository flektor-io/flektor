#!/usr/bin/env python3
"""Check first-party Rust and TypeScript license metadata and release artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import zipfile
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from generate_sboms import RUST_PUBLIC_PACKAGES


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ArtifactKind(str, Enum):
    RUST = "Rust crate"
    NPM = "npm tarball"


@dataclass(frozen=True)
class LicensePolicy:
    contents: bytes
    digest: str

    @classmethod
    def from_file(cls, path: Path) -> LicensePolicy:
        contents = path.read_bytes()
        return cls(contents, hashlib.sha256(contents).hexdigest())

    def accepts(self, value: str | None) -> bool:
        return value == "MIT"

    def matches(self, contents: bytes) -> bool:
        return hashlib.sha256(contents).hexdigest() == self.digest


class LicenseChecker:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root
        self.policy = LicensePolicy.from_file(root / "LICENSE")

    def run(self) -> list[str]:
        errors: list[str] = []
        license_text = self.policy.contents.decode("utf-8")
        if not license_text.startswith("MIT License\n"):
            errors.append("root LICENSE does not contain the MIT license text")
        if "Copyright (c) 2026 Flektor contributors" not in license_text:
            errors.append("root LICENSE does not name Flektor contributors as the copyright holder")

        try:
            result = subprocess.run(
                ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
                cwd=self.root,
                check=True,
                capture_output=True,
                text=True,
            )
            packages = json.loads(result.stdout)["packages"]
        except (OSError, subprocess.CalledProcessError, json.JSONDecodeError, KeyError):
            errors.append("Cargo manifests could not be read with cargo metadata")
            packages = []
        for package in packages:
            if not self.policy.accepts(package.get("license")):
                errors.append(f"Cargo package {package['name']} must declare MIT")

        manifests = sorted((self.root / "sdk/typescript/packages").glob("*/package.json"))
        if not manifests:
            errors.append("TypeScript package manifests were not found")
        for manifest in manifests:
            try:
                package = json.loads(manifest.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                errors.append(f"{manifest.relative_to(self.root)} could not be read")
                continue
            if not self.policy.accepts(package.get("license")):
                errors.append(f"{manifest.relative_to(self.root)} must declare MIT")

        for relative in (
            "sdk/typescript/packages/sdk/LICENSE",
            "sdk/typescript/packages/sdk/THIRD-PARTY-NOTICES.txt",
            "THIRD-PARTY-NOTICES.txt",
        ):
            path = self.root / relative
            if not path.is_file():
                errors.append(f"{relative} is missing")
            elif relative.endswith("/LICENSE") and not self.policy.matches(path.read_bytes()):
                errors.append(f"{relative} differs from the root LICENSE")
            elif relative.endswith("THIRD-PARTY-NOTICES.txt") and not path.read_bytes().strip():
                errors.append(f"{relative} is empty")
            elif relative.endswith("THIRD-PARTY-NOTICES.txt"):
                errors.extend(self.stale_components(relative, path.read_text(encoding="utf-8")))
        # A package archive only holds the files of its own directory.
        for manifest_path in RUST_PUBLIC_PACKAGES.values():
            errors.extend(self.package_files(self.root / Path(manifest_path).parent))
        launcher = self.root / "apps/cli/npm/cli/package.json"
        if "THIRD-PARTY-NOTICES.txt" not in json.loads(launcher.read_text(encoding="utf-8"))["files"]:
            errors.append("apps/cli/npm/cli/package.json must publish THIRD-PARTY-NOTICES.txt")
        return errors

    def package_files(self, directory: Path) -> list[str]:
        """Report the license files that a publishable Rust package lacks."""
        label = directory.relative_to(self.root) if directory.is_relative_to(self.root) else directory
        errors: list[str] = []
        license_path = directory / "LICENSE"
        if not license_path.is_file() or not self.policy.matches(license_path.read_bytes()):
            errors.append(f"{label}/LICENSE is missing or differs from the root LICENSE")
        notices = directory / "THIRD-PARTY-NOTICES.txt"
        if not notices.is_file() or not notices.read_bytes().strip():
            errors.append(f"{label}/THIRD-PARTY-NOTICES.txt is missing or empty")
        return errors

    def stale_components(self, relative: str, notices: str) -> list[str]:
        """Report notices for a Rust version that is not locked, without cargo-about."""
        lock = (self.root / "Cargo.lock").read_text(encoding="utf-8")
        locked = set(re.findall(r'^name = "(.+)"\nversion = "(.+)"$', lock, re.MULTILINE))
        listed = set(re.findall(r"^(\S+) (\S+) \(Rust\)$", notices, re.MULTILINE))
        stale = sorted(listed - locked)
        if not stale:
            return []
        name, version = stale[0]
        return [
            f"{relative} lists {len(stale)} components that are not in Cargo.lock, such as {name} {version}; "
            "run `python3 scripts/internal/generate_third_party_notices.py --write`"
        ]


class ArtifactLicenseChecker:
    def __init__(self, artifact_root: Path, policy: LicensePolicy) -> None:
        self.root = artifact_root
        self.policy = policy

    def run(self) -> list[str]:
        errors: list[str] = []
        self._check_tarballs("rust", "*.crate", ArtifactKind.RUST, errors)
        self._check_tarballs("typescript", "*.tgz", ArtifactKind.NPM, errors)
        self._check_native_archives(errors)
        return errors

    def _check_tarballs(
        self, directory: str, pattern: str, kind: ArtifactKind, errors: list[str]
    ) -> None:
        paths = sorted((self.root / directory).glob(pattern))
        if not paths:
            errors.append(f"no {kind.value} found under {directory}")
        for path in paths:
            try:
                with tarfile.open(path, "r:*") as archive:
                    members = [item for item in archive.getmembers() if item.isfile()]
                    license_items = [item for item in members if item.name.endswith("/LICENSE")]
                    notices = [item for item in members if item.name.endswith("/THIRD-PARTY-NOTICES.txt")]
                    if not license_items:
                        errors.append(f"{kind.value} {path.name} is missing LICENSE")
                    elif not any(
                        (stream := archive.extractfile(item)) is not None
                        and self.policy.matches(stream.read())
                        for item in license_items
                    ):
                        errors.append(f"{kind.value} {path.name} has no LICENSE identical to the root")
                    if not notices:
                        errors.append(f"{kind.value} {path.name} is missing THIRD-PARTY-NOTICES.txt")
                    elif not any(
                        (stream := archive.extractfile(item)) is not None and stream.read().strip()
                        for item in notices
                    ):
                        errors.append(f"{kind.value} {path.name} has empty third-party notices")
                    if kind is ArtifactKind.RUST:
                        manifest = next((item for item in members if item.name.endswith("/Cargo.toml")), None)
                        stream = archive.extractfile(manifest) if manifest else None
                        if stream is None or b'license = "MIT"' not in stream.read():
                            errors.append(f"Rust crate {path.name} does not declare license = MIT")
                    else:
                        manifest = next((item for item in members if item.name == "package/package.json"), None)
                        stream = archive.extractfile(manifest) if manifest else None
                        if stream is None or json.loads(stream.read()).get("license") != "MIT":
                            errors.append(f"npm tarball {path.name} does not declare MIT in package.json")
            except (OSError, tarfile.TarError, json.JSONDecodeError):
                errors.append(f"{kind.value} {path.name} could not be inspected")

    def _check_native_archives(self, errors: list[str]) -> None:
        inventory = REPOSITORY_ROOT / "sdk/metadata/inventory/native-host-support.json"
        try:
            support = json.loads(inventory.read_text(encoding="utf-8"))
            targets = [item for item in support["targets"] if item.get("release", True)]
            artifact_profile = support["artifact"]["profile"]
        except (OSError, KeyError, json.JSONDecodeError):
            errors.append("native target inventory could not be read")
            return
        for target in targets:
            identity = f"{target['triple']}/{artifact_profile}"
            path = self.root / "native" / f"flektor-native-host-{target['triple']}-{artifact_profile}.zip"
            if not path.is_file():
                errors.append(f"native bridge {identity} archive is missing")
                continue
            try:
                with zipfile.ZipFile(path) as archive:
                    required = {
                        target["library"], target["processHost"], "bridge-manifest.json",
                        "provenance.json", "THIRD-PARTY-NOTICES.txt", "LICENSE",
                    }
                    names = set(archive.namelist())
                    if "LICENSE" not in names:
                        errors.append(f"native bridge {identity} archive is missing LICENSE")
                    if "THIRD-PARTY-NOTICES.txt" not in names:
                        errors.append(
                            f"native bridge {identity} archive is missing THIRD-PARTY-NOTICES.txt"
                        )
                    if names != required:
                        errors.append(f"native bridge {identity} archive has unexpected contents")
                    if "LICENSE" in names and not self.policy.matches(archive.read("LICENSE")):
                        errors.append(f"native bridge {identity} LICENSE differs from the root LICENSE")
                    if "THIRD-PARTY-NOTICES.txt" not in names or not archive.read("THIRD-PARTY-NOTICES.txt").strip():
                        errors.append(f"native bridge {identity} has missing or empty third-party notices")
            except (OSError, zipfile.BadZipFile, KeyError):
                errors.append(f"native bridge {identity} archive could not be inspected")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-root", type=Path, help="also inspect staged release packages")
    args = parser.parse_args()
    checker = LicenseChecker()
    errors = checker.run()
    if args.artifact_root is not None:
        errors.extend(ArtifactLicenseChecker(args.artifact_root, checker.policy).run())
    if errors:
        print("\n".join(f"license check: {error}" for error in errors), file=sys.stderr)
        return 1
    print("License manifests and staged third-party notices are present and valid.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
