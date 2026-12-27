#!/usr/bin/env python3
"""Create and verify the exact file inventory for a validated release candidate."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
STABLE_TAG = re.compile(r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
REVISION = re.compile(r"^[0-9a-f]{7,64}$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")


class CandidateDigestError(ValueError):
    """Raised when a candidate's exact file inventory cannot be verified."""


def _validate_identity(release_tag: str, source_revision: str) -> None:
    if STABLE_TAG.fullmatch(release_tag) is None:
        raise CandidateDigestError("release tag must be an explicit stable vX.Y.Z tag")
    if REVISION.fullmatch(source_revision) is None:
        raise CandidateDigestError("source revision must be a lowercase hexadecimal Git revision")


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _files(root: Path) -> list[Path]:
    if not root.is_dir():
        raise CandidateDigestError(f"release candidate root is not a directory: {root}")
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise CandidateDigestError(f"release candidate cannot contain symlinks: {path}")
        if path.is_file():
            files.append(path)
    if not files:
        raise CandidateDigestError("release candidate inventory is empty")
    return files


def create_manifest(
    root: Path, *, release_tag: str, source_revision: str
) -> dict[str, Any]:
    _validate_identity(release_tag, source_revision)
    root = root.resolve()
    entries = [
        {
            "path": path.relative_to(root).as_posix(),
            "bytes": path.stat().st_size,
            "sha256": _digest(path),
        }
        for path in _files(root)
    ]
    return {
        "schemaVersion": SCHEMA_VERSION,
        "releaseTag": release_tag,
        "sourceRevision": source_revision,
        "artifacts": entries,
    }


def verify_manifest(
    root: Path,
    manifest_path: Path,
    *,
    release_tag: str,
    source_revision: str,
) -> dict[str, Any]:
    _validate_identity(release_tag, source_revision)
    root = root.resolve()
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CandidateDigestError(f"candidate digest manifest cannot be read: {error}") from error
    if (
        not isinstance(manifest, dict)
        or set(manifest) != {"schemaVersion", "releaseTag", "sourceRevision", "artifacts"}
        or manifest.get("schemaVersion") != SCHEMA_VERSION
        or manifest.get("releaseTag") != release_tag
        or manifest.get("sourceRevision") != source_revision
        or not isinstance(manifest.get("artifacts"), list)
        or not manifest["artifacts"]
    ):
        raise CandidateDigestError("candidate digest manifest has an unsupported shape or identity")

    expected: dict[str, tuple[int, str]] = {}
    for entry in manifest["artifacts"]:
        if not isinstance(entry, dict) or set(entry) != {"path", "bytes", "sha256"}:
            raise CandidateDigestError("candidate digest manifest has an invalid artifact entry")
        relative = entry["path"]
        byte_count = entry["bytes"]
        digest = entry["sha256"]
        if (
            not isinstance(relative, str)
            or not relative
            or Path(relative).is_absolute()
            or ".." in Path(relative).parts
            or not isinstance(byte_count, int)
            or isinstance(byte_count, bool)
            or byte_count < 0
            or not isinstance(digest, str)
            or SHA256.fullmatch(digest) is None
            or relative in expected
        ):
            raise CandidateDigestError("candidate digest manifest has an invalid artifact entry")
        expected[relative] = (byte_count, digest)

    actual_paths = {path.relative_to(root).as_posix(): path for path in _files(root)}
    if set(actual_paths) != set(expected):
        raise CandidateDigestError("release candidate files differ from the validated inventory")
    for relative, path in actual_paths.items():
        byte_count, digest = expected[relative]
        if path.stat().st_size != byte_count or _digest(path) != digest:
            raise CandidateDigestError(
                f"release candidate bytes differ from the validated inventory: {relative}"
            )
    return manifest


def verify_existing_runtime_assets(candidate_root: Path, existing_root: Path) -> int:
    candidate_root = candidate_root.resolve()
    existing_root = existing_root.resolve()
    native_root = candidate_root / "native"
    candidate_assets = [native_root / "native-host-manifest.json"]
    candidate_assets.extend(sorted(native_root.glob("flektor-native-host-*.zip")))
    candidate_by_name = {path.name: path for path in candidate_assets if path.is_file()}
    if len(candidate_by_name) != len(candidate_assets) or len(candidate_assets) < 2:
        raise CandidateDigestError("validated candidate is missing unique native runtime assets")

    if not existing_root.exists():
        return 0
    if not existing_root.is_dir():
        raise CandidateDigestError("existing runtime asset download is not a directory")

    existing_assets = sorted(existing_root.rglob("*"))
    checked = 0
    for existing in existing_assets:
        if existing.is_symlink():
            raise CandidateDigestError("existing runtime assets cannot contain symlinks")
        if not existing.is_file():
            continue
        candidate = candidate_by_name.get(existing.name)
        if candidate is None:
            raise CandidateDigestError(
                f"existing release runtime asset is not in the validated candidate: {existing.name}"
            )
        if existing.stat().st_size != candidate.stat().st_size or _digest(existing) != _digest(candidate):
            raise CandidateDigestError(
                f"existing release runtime asset differs from the validated candidate: {existing.name}"
            )
        checked += 1
    return checked


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--root", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    create.add_argument("--release-tag", required=True)
    create.add_argument("--source-revision", required=True)
    verify = commands.add_parser("verify")
    verify.add_argument("--root", type=Path, required=True)
    verify.add_argument("--manifest", type=Path, required=True)
    verify.add_argument("--release-tag", required=True)
    verify.add_argument("--source-revision", required=True)
    existing = commands.add_parser("verify-existing-runtime-assets")
    existing.add_argument("--candidate-root", type=Path, required=True)
    existing.add_argument("--existing-root", type=Path, required=True)
    arguments = parser.parse_args()
    try:
        if arguments.command == "create":
            manifest = create_manifest(
                arguments.root,
                release_tag=arguments.release_tag,
                source_revision=arguments.source_revision,
            )
            arguments.output.parent.mkdir(parents=True, exist_ok=True)
            arguments.output.write_text(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
        elif arguments.command == "verify":
            manifest = verify_manifest(
                arguments.root,
                arguments.manifest,
                release_tag=arguments.release_tag,
                source_revision=arguments.source_revision,
            )
        else:
            checked = verify_existing_runtime_assets(
                arguments.candidate_root, arguments.existing_root
            )
    except (CandidateDigestError, OSError) as error:
        parser.exit(1, f"release_candidate_digests: {error}\n")
    if arguments.command == "verify-existing-runtime-assets":
        print(f"verified {checked} pre-existing runtime release assets")
    else:
        print(f"verified {len(manifest['artifacts'])} release candidate files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
