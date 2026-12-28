#!/usr/bin/env python3
"""Write and verify portable provenance records for native Host build outputs."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import sys
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
REVISION_PATTERN = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
IMAGE_DIGEST_PATTERN = re.compile(r"(?:[^@\s]+@)?sha256:[0-9a-f]{64}")


def artifact_descriptor(path: Path, record_directory: Path) -> dict[str, Any]:
    resolved = path.resolve(strict=True)
    try:
        relative = resolved.relative_to(record_directory.resolve())
    except ValueError:
        raise ValueError("native build outputs must share the build-record directory") from None
    if not resolved.is_file():
        raise FileNotFoundError("native build output is missing")
    digest = hashlib.sha256()
    byte_count = 0
    with resolved.open("rb") as artifact:
        while chunk := artifact.read(1024 * 1024):
            byte_count += len(chunk)
            digest.update(chunk)
    if byte_count == 0:
        raise ValueError("native build output is empty")
    return {
        "file": relative.as_posix(),
        "bytes": byte_count,
        "sha256": digest.hexdigest(),
    }


def _default_builder_paths() -> set[str]:
    home = Path.home().resolve()
    cargo_home = Path(os.environ.get("CARGO_HOME", home / ".cargo")).expanduser().resolve()
    rustup_home = Path(os.environ.get("RUSTUP_HOME", home / ".rustup")).expanduser().resolve()
    return {str(path) for path in (home, cargo_home, rustup_home)}


def _normalized_builder_paths(paths: list[str]) -> list[str]:
    normalized = {path.replace("\\", "/").rstrip("/") for path in paths if path.strip()}
    return sorted(normalized, key=lambda path: (path.casefold(), path))


def write_record(
    *,
    record_path: Path,
    source_revision: str,
    target: str,
    rustc_version: str,
    library: Path,
    process_host: Path,
    command: list[str],
    builder_paths: list[str] | None = None,
    docker_image: str | None = None,
    docker_image_digest: str | None = None,
) -> dict[str, Any]:
    revision = source_revision.lower()
    if REVISION_PATTERN.fullmatch(revision) is None:
        raise ValueError("source revision must be a full hexadecimal commit SHA")
    if not target or any(character.isspace() for character in target):
        raise ValueError("target triple must be a non-empty token")
    if not rustc_version.strip():
        raise ValueError("rustc -vV output must not be empty")
    if not command or any(not item for item in command):
        raise ValueError("build command must contain at least one non-empty argument")
    if (docker_image is None) != (docker_image_digest is None):
        raise ValueError("Docker image and digest must be supplied together")
    if target.endswith(("-unknown-linux-gnu", "-unknown-linux-musl")):
        if docker_image is None or IMAGE_DIGEST_PATTERN.fullmatch(docker_image_digest or "") is None:
            raise ValueError("Linux build records require the immutable Docker image digest")

    record_path.parent.mkdir(parents=True, exist_ok=True)
    builder_path_values = _default_builder_paths()
    builder_path_values.update(builder_paths or [])
    record = {
        "schemaVersion": SCHEMA_VERSION,
        "sourceRevision": revision,
        "target": target,
        "rustcVersion": rustc_version.strip(),
        "host": {"os": platform.system(), "architecture": platform.machine()},
        "dockerImage": (
            {"reference": docker_image, "digest": docker_image_digest}
            if docker_image is not None
            else None
        ),
        "command": command,
        "builderPaths": _normalized_builder_paths(list(builder_path_values)),
        "artifacts": {
            "library": artifact_descriptor(library, record_path.parent),
            "processHost": artifact_descriptor(process_host, record_path.parent),
        },
    }
    record_path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return record


def _safe_artifact_path(record_directory: Path, relative_path: str) -> Path:
    path = Path(relative_path)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("build record contains a non-portable artifact path")
    resolved = (record_directory / path).resolve()
    try:
        resolved.relative_to(record_directory.resolve())
    except ValueError:
        raise ValueError("build record artifact path escapes its directory") from None
    return resolved


def _path_bytes(builder_path: str) -> set[bytes]:
    normalized = builder_path.replace("\\", "/").rstrip("/")
    variants = {normalized, normalized.replace("/", "\\")}
    return {variant.casefold().encode("utf-8") for variant in variants if len(variant) >= 6}


def verify_record(
    record_path: Path,
    *,
    expected_source_revision: str | None = None,
    scan_files: list[Path] | None = None,
) -> dict[str, Any]:
    record = json.loads(record_path.read_text(encoding="utf-8"))
    if not isinstance(record, dict) or record.get("schemaVersion") != SCHEMA_VERSION:
        raise ValueError("unsupported native build-record schema")
    if REVISION_PATTERN.fullmatch(str(record.get("sourceRevision", ""))) is None:
        raise ValueError("build record has an invalid source revision")
    if expected_source_revision is not None and record["sourceRevision"] != expected_source_revision.lower():
        raise ValueError("native build record source revision does not match the release commit")
    if not isinstance(record.get("target"), str) or not record["target"]:
        raise ValueError("build record has no target triple")
    if not isinstance(record.get("rustcVersion"), str) or not record["rustcVersion"].strip():
        raise ValueError("build record has no rustc -vV output")
    if not isinstance(record.get("command"), list) or not record["command"]:
        raise ValueError("build record has no build command")
    if not isinstance(record.get("builderPaths"), list):
        raise ValueError("build record has no builder-path inventory")
    docker_image = record.get("dockerImage")
    if record["target"].endswith(("-unknown-linux-gnu", "-unknown-linux-musl")):
        if (
            not isinstance(docker_image, dict)
            or not isinstance(docker_image.get("reference"), str)
            or IMAGE_DIGEST_PATTERN.fullmatch(str(docker_image.get("digest", ""))) is None
        ):
            raise ValueError("Linux build record has no immutable Docker image digest")

    artifacts = record.get("artifacts")
    if not isinstance(artifacts, dict) or set(artifacts) != {"library", "processHost"}:
        raise ValueError("build record must identify the library and process Host")
    paths_to_scan = list(scan_files or [])
    for descriptor in artifacts.values():
        if not isinstance(descriptor, dict):
            raise ValueError("build record has an invalid artifact entry")
        path = _safe_artifact_path(record_path.parent, str(descriptor.get("file", "")))
        if not path.is_file():
            raise FileNotFoundError("native build output named by the record is missing")
        data = path.read_bytes()
        if descriptor.get("bytes") != len(data):
            raise ValueError("native build output size does not match its build record")
        if descriptor.get("sha256") != hashlib.sha256(data).hexdigest():
            raise ValueError("native build output digest does not match its build record")
        paths_to_scan.append(path)

    builder_needles = {
        needle
        for value in record["builderPaths"]
        if isinstance(value, str)
        for needle in _path_bytes(value)
    }
    for path in paths_to_scan:
        data = path.read_bytes().lower()
        if any(needle in data for needle in builder_needles):
            raise ValueError("a recorded builder path is present in a published build input")
    return record


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="operation", required=True)
    write = subparsers.add_parser("write")
    write.add_argument("--record", type=Path, required=True)
    write.add_argument("--source-revision", required=True)
    write.add_argument("--target", required=True)
    write.add_argument("--rustc-version-file", type=Path, required=True)
    write.add_argument("--library", type=Path, required=True)
    write.add_argument("--process-host", type=Path, required=True)
    write.add_argument("--command", action="append", required=True)
    write.add_argument("--builder-path", action="append", default=[])
    write.add_argument("--docker-image")
    write.add_argument("--docker-image-digest")

    verify = subparsers.add_parser("verify")
    verify.add_argument("--record", type=Path, required=True)
    verify.add_argument("--expected-source-revision")
    verify.add_argument("--scan-file", type=Path, action="append", default=[])
    return parser


def main() -> int:
    arguments = _parser().parse_args()
    try:
        if arguments.operation == "write":
            rustc_version = arguments.rustc_version_file.read_text(encoding="utf-8")
            write_record(
                record_path=arguments.record,
                source_revision=arguments.source_revision,
                target=arguments.target,
                rustc_version=rustc_version,
                library=arguments.library,
                process_host=arguments.process_host,
                command=arguments.command,
                builder_paths=arguments.builder_path,
                docker_image=arguments.docker_image,
                docker_image_digest=arguments.docker_image_digest,
            )
            verify_record(arguments.record, expected_source_revision=arguments.source_revision)
            print(f"Wrote verified native build record: {arguments.record}")
        else:
            verify_record(
                arguments.record,
                expected_source_revision=arguments.expected_source_revision,
                scan_files=arguments.scan_file,
            )
            print(f"Verified native build record: {arguments.record}")
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
