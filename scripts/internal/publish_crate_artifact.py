#!/usr/bin/env python3
"""Publish an already validated Cargo .crate archive without repackaging it."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import struct
import sys
import tarfile
import time
import tomllib
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


CRATES_IO_API = "https://crates.io/api/v1"
USER_AGENT = "flektor-release-artifact-publisher/1.0"


class CratePublishError(ValueError):
    """Raised when the exact Cargo archive cannot be published safely."""


def crate_metadata(crate_path: Path) -> tuple[dict[str, Any], bytes]:
    try:
        with tarfile.open(crate_path, mode="r:gz") as archive:
            manifests = [
                member
                for member in archive.getmembers()
                if member.isfile() and member.name.count("/") == 1 and member.name.endswith("/Cargo.toml")
            ]
            if len(manifests) != 1:
                raise CratePublishError("Cargo archive must contain exactly one root Cargo.toml")
            manifest_member = manifests[0]
            source = archive.extractfile(manifest_member)
            if source is None:
                raise CratePublishError("Cargo archive root Cargo.toml cannot be read")
            manifest = tomllib.loads(source.read().decode("utf-8"))
            root_name = manifest_member.name.split("/", 1)[0]
            return _publish_metadata(manifest, root_name, archive), crate_path.read_bytes()
    except (OSError, UnicodeDecodeError, tarfile.TarError, tomllib.TOMLDecodeError) as error:
        raise CratePublishError(f"Cargo archive cannot be read: {error}") from error


def _publish_metadata(
    manifest: dict[str, Any], root_name: str, archive: tarfile.TarFile
) -> dict[str, Any]:
    package = manifest.get("package")
    if not isinstance(package, dict):
        raise CratePublishError("Cargo archive manifest has no package table")
    name = package.get("name")
    version = package.get("version")
    if not isinstance(name, str) or not isinstance(version, str) or root_name != f"{name}-{version}":
        raise CratePublishError("Cargo archive name and version do not match its package manifest")

    dependencies: list[dict[str, Any]] = []
    for kind, table_name in (
        ("normal", "dependencies"),
        ("build", "build-dependencies"),
        ("dev", "dev-dependencies"),
    ):
        dependencies.extend(_dependencies(manifest.get(table_name, {}), kind, None))
    targets = manifest.get("target", {})
    if not isinstance(targets, dict):
        raise CratePublishError("Cargo archive target dependencies are invalid")
    for target, tables in sorted(targets.items()):
        if not isinstance(target, str) or not isinstance(tables, dict):
            raise CratePublishError("Cargo archive target dependencies are invalid")
        for kind, table_name in (
            ("normal", "dependencies"),
            ("build", "build-dependencies"),
            ("dev", "dev-dependencies"),
        ):
            dependencies.extend(_dependencies(tables.get(table_name, {}), kind, target))

    readme_declaration = package.get("readme")
    readme_file: str | None
    if isinstance(readme_declaration, str):
        readme_file = readme_declaration
    elif readme_declaration is True:
        readme_file = "README.md"
    else:
        readme_file = None
    readme: str | None = None
    if readme_file is not None:
        try:
            member = archive.extractfile(f"{root_name}/{readme_file}")
        except KeyError:
            member = None
        if member is not None:
            readme = member.read().decode("utf-8")

    metadata = {
        "name": name,
        "vers": version,
        "deps": dependencies,
        "features": package.get("features", {}),
        "authors": package.get("authors", []),
        "description": package.get("description"),
        "documentation": package.get("documentation"),
        "homepage": package.get("homepage"),
        "readme": readme,
        "readme_file": readme_file,
        "keywords": package.get("keywords", []),
        "categories": package.get("categories", []),
        "license": package.get("license"),
        "license_file": package.get("license-file"),
        "repository": package.get("repository"),
        "badges": package.get("badges", {}),
        "links": package.get("links"),
        "rust_version": package.get("rust-version"),
    }
    if not isinstance(metadata["deps"], list) or not isinstance(metadata["features"], dict):
        raise CratePublishError("Cargo archive publish metadata is invalid")
    return metadata


def _dependencies(
    value: Any, kind: str, target: str | None
) -> list[dict[str, Any]]:
    if value == {} or value is None:
        return []
    if not isinstance(value, dict):
        raise CratePublishError("Cargo archive dependency table is invalid")
    result: list[dict[str, Any]] = []
    for alias, declaration in sorted(value.items()):
        if isinstance(declaration, str):
            declaration = {"version": declaration}
        if not isinstance(alias, str) or not isinstance(declaration, dict):
            raise CratePublishError("Cargo archive dependency declaration is invalid")
        original_name = declaration.get("package", alias)
        version_req = declaration.get("version")
        if not isinstance(original_name, str) or not isinstance(version_req, str):
            raise CratePublishError(f"published dependency is missing its name or version: {alias}")
        features = declaration.get("features", [])
        if not isinstance(features, list) or any(not isinstance(feature, str) for feature in features):
            raise CratePublishError(f"published dependency features are invalid: {alias}")
        registry = declaration.get("registry")
        if registry is not None and not isinstance(registry, str):
            raise CratePublishError(f"published dependency registry is invalid: {alias}")
        result.append(
            {
                "name": original_name,
                "version_req": version_req,
                "features": features,
                "optional": declaration.get("optional", False),
                "default_features": declaration.get("default-features", True),
                "target": target,
                "kind": kind,
                "registry": registry,
                "explicit_name_in_toml": alias if alias != original_name else None,
            }
        )
    return result


class CratesIoPublisher:
    def __init__(
        self,
        api_url: str = CRATES_IO_API,
        *,
        timeout_seconds: float = 30,
        poll_interval_seconds: float = 2,
        publish_timeout_seconds: float = 120,
    ) -> None:
        if not api_url.startswith("https://") and not api_url.startswith("http://127.0.0.1"):
            raise CratePublishError("crates.io API URL must use HTTPS")
        self.api_url = api_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.publish_timeout_seconds = publish_timeout_seconds

    def publish(self, crate_path: Path, token: str) -> str:
        if not token or token.strip() != token or any(char in token for char in "\r\n"):
            raise CratePublishError("crates.io token is missing or invalid")
        metadata, crate_bytes = crate_metadata(crate_path)
        digest = hashlib.sha256(crate_bytes).hexdigest()
        existing = self._existing_checksum(metadata["name"], metadata["vers"])
        if existing is not None:
            if existing != digest:
                raise CratePublishError(
                    f"crates.io already contains different bytes for {metadata['name']}@{metadata['vers']}"
                )
            return digest

        payload = self._upload_body(metadata, crate_bytes)
        request = Request(
            f"{self.api_url}/crates/new",
            data=payload,
            method="PUT",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            },
        )
        try:
            with urlopen(request, timeout=self.timeout_seconds) as response:
                if not 200 <= response.status < 300:
                    raise CratePublishError(f"crates.io upload returned HTTP {response.status}")
                response.read()
        except HTTPError as error:
            # A retry after a successful upload may see a conflict; accept it only if the
            # registry's immutable checksum proves that the already published bytes match.
            existing = self._existing_checksum(metadata["name"], metadata["vers"])
            if existing == digest:
                return digest
            raise CratePublishError(
                f"crates.io upload failed with HTTP {error.code}: {self._error_detail(error)}"
            ) from error
        except (URLError, TimeoutError) as error:
            raise CratePublishError("crates.io upload request failed") from error

        deadline = time.monotonic() + self.publish_timeout_seconds
        while True:
            existing = self._existing_checksum(metadata["name"], metadata["vers"])
            if existing == digest:
                return digest
            if existing is not None:
                raise CratePublishError(
                    f"crates.io published different bytes for {metadata['name']}@{metadata['vers']}"
                )
            if time.monotonic() >= deadline:
                raise CratePublishError(
                    f"crates.io has not exposed {metadata['name']}@{metadata['vers']} after upload"
                )
            time.sleep(self.poll_interval_seconds)

    def _existing_checksum(self, name: str, version: str) -> str | None:
        url = f"{self.api_url}/crates/{quote(name, safe='')}/{quote(version, safe='')}"
        request = Request(url, headers={"Accept": "application/json", "User-Agent": USER_AGENT})
        try:
            with urlopen(request, timeout=self.timeout_seconds) as response:
                if response.status != 200:
                    raise CratePublishError(f"crates.io version lookup returned HTTP {response.status}")
                document = json.loads(response.read().decode("utf-8"))
        except HTTPError as error:
            if error.code == 404:
                return None
            raise CratePublishError(
                f"crates.io version lookup failed with HTTP {error.code}"
            ) from error
        except (URLError, TimeoutError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise CratePublishError("crates.io version lookup failed") from error
        checksum = document.get("version", {}).get("checksum") if isinstance(document, dict) else None
        if not isinstance(checksum, str) or len(checksum) != 64:
            raise CratePublishError("crates.io version response has no SHA-256 checksum")
        return checksum

    @staticmethod
    def _upload_body(metadata: dict[str, Any], crate_bytes: bytes) -> bytes:
        metadata_bytes = json.dumps(metadata, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if len(metadata_bytes) > 0xFFFFFFFF or len(crate_bytes) > 0xFFFFFFFF:
            raise CratePublishError("crates.io upload exceeds the registry framing limit")
        return (
            struct.pack("<I", len(metadata_bytes))
            + metadata_bytes
            + struct.pack("<I", len(crate_bytes))
            + crate_bytes
        )

    @staticmethod
    def _error_detail(error: HTTPError) -> str:
        try:
            document = json.loads(error.read().decode("utf-8"))
            errors = document.get("errors", [])
            detail = "; ".join(
                entry.get("detail", "") for entry in errors if isinstance(entry, dict)
            )
            return detail[:500] or "registry rejected the upload"
        except (UnicodeDecodeError, json.JSONDecodeError, OSError):
            return "registry rejected the upload"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--crate", type=Path, required=True)
    arguments = parser.parse_args()
    token = os.environ.get("CARGO_REGISTRY_TOKEN", "")
    try:
        digest = CratesIoPublisher().publish(arguments.crate, token)
    except (CratePublishError, OSError) as error:
        parser.exit(1, f"publish_crate_artifact: {error}\n")
    print(f"published or verified {arguments.crate.name} sha256:{digest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
