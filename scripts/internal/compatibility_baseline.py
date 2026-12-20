#!/usr/bin/env python3
"""Validate and resolve the versioned Rust API and protobuf compatibility baselines."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = Path("api/compatibility-baseline.json")
REFERENCE_PATH = Path("api/semver-baseline.txt")
INITIAL_BASELINE = "1c435cbad62ee2afcb9c312cd5705bae3d877520"
INITIAL_PROTOCOL_BASELINE = "6be0817a9d3f933423812c21e854c5c5801128e7"
INITIAL_BASELINE_FETCH_REFS = {
    INITIAL_BASELINE: "refs/tags/baseline/semver-1.0.0",
    INITIAL_PROTOCOL_BASELINE: "refs/tags/baseline/protocol-v0.1.0",
}
SURFACES = {"rust-api": "baseline", "protobuf": "protocolBaseline"}
STABLE_TAG = re.compile(r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
COMMIT = re.compile(r"^[0-9a-f]{40}$")


class CompatibilityBaselineError(ValueError):
    """Raised when the checked-in baseline metadata is incomplete or unavailable."""


def _git(root: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *arguments],
        cwd=root,
        capture_output=True,
        check=False,
        text=True,
    )


def _load_manifest(root: Path) -> dict[str, Any]:
    try:
        manifest = json.loads((root / MANIFEST_PATH).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CompatibilityBaselineError(
            f"compatibility baseline manifest cannot be read: {error}"
        ) from error
    if not isinstance(manifest, dict):
        raise CompatibilityBaselineError("compatibility baseline manifest must be an object")
    return manifest


def _baseline_reference_file(root: Path) -> str:
    try:
        lines = (root / REFERENCE_PATH).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as error:
        raise CompatibilityBaselineError(
            f"compatibility baseline reference cannot be read: {error}"
        ) from error
    if len(lines) != 1 or not lines[0] or lines[0] != lines[0].strip():
        raise CompatibilityBaselineError(
            "api/semver-baseline.txt must contain exactly one unpadded reference"
        )
    return lines[0]


def _stable_version(tag: str, *, label: str) -> tuple[int, int, int]:
    match = STABLE_TAG.fullmatch(tag)
    if match is None:
        raise CompatibilityBaselineError(f"{label} must be an explicit stable vX.Y.Z tag")
    return tuple(int(part) for part in match.groups())


def _require_commit(root: Path, reference: str, *, require_ancestor: bool = True) -> None:
    if COMMIT.fullmatch(reference) is None:
        raise CompatibilityBaselineError("commit baselines must be lowercase 40-character Git SHAs")
    if _git(root, "cat-file", "-e", f"{reference}^{{commit}}").returncode != 0:
        fetch_ref = INITIAL_BASELINE_FETCH_REFS.get(reference)
        if fetch_ref is not None:
            _git(root, "fetch", "--no-tags", "--depth=1", "origin", f"{fetch_ref}:{fetch_ref}")
        if _git(root, "cat-file", "-e", f"{reference}^{{commit}}").returncode != 0:
            raise CompatibilityBaselineError(f"compatibility baseline commit is unavailable: {reference}")
    if require_ancestor and _git(root, "merge-base", "--is-ancestor", reference, "HEAD").returncode != 0:
        raise CompatibilityBaselineError(
            f"compatibility baseline commit is not an ancestor of this checkout: {reference}"
        )


def _require_tag(root: Path, reference: str) -> tuple[int, int, int]:
    version = _stable_version(reference, label="tag baseline")
    commit_ref = f"refs/tags/{reference}^{{commit}}"
    if _git(root, "rev-parse", "--verify", commit_ref).returncode != 0:
        raise CompatibilityBaselineError(f"compatibility baseline tag is unavailable: {reference}")
    if _git(root, "merge-base", "--is-ancestor", commit_ref, "HEAD").returncode != 0:
        raise CompatibilityBaselineError(
            f"compatibility baseline tag is not an ancestor of this checkout: {reference}"
        )
    return version


def validate_baseline(
    repository_root: Path = ROOT,
    *,
    surface: str = "rust-api",
    for_release_tag: str | None = None,
) -> str:
    """Validate the manifest and return the exact Git reference for one compatibility surface."""
    root = repository_root.resolve()
    manifest = _load_manifest(root)
    if surface not in SURFACES:
        raise CompatibilityBaselineError(f"unsupported compatibility surface: {surface}")
    expected_keys = {
        "schemaVersion",
        "initialRelease",
        "initialBaseline",
        "initialProtocolBaseline",
        "releaseTag",
        "phase",
        "baseline",
        "protocolBaseline",
        "afterPublication",
    }
    if set(manifest) != expected_keys or manifest.get("schemaVersion") != 2:
        raise CompatibilityBaselineError("compatibility baseline manifest has an unsupported shape")
    if (
        manifest.get("initialRelease") != "0.1.0"
        or manifest.get("initialBaseline") != INITIAL_BASELINE
        or manifest.get("initialProtocolBaseline") != INITIAL_PROTOCOL_BASELINE
    ):
        raise CompatibilityBaselineError("the versioned initial compatibility baseline was changed")

    release_tag = manifest.get("releaseTag")
    if not isinstance(release_tag, str):
        raise CompatibilityBaselineError("manifest releaseTag must be a string")
    release_version = _stable_version(release_tag, label="manifest releaseTag")
    phase = manifest.get("phase")
    references: dict[str, str] = {}
    for current_surface, key in SURFACES.items():
        entry = manifest.get(key)
        if not isinstance(entry, dict) or set(entry) != {"kind", "ref"}:
            raise CompatibilityBaselineError(
                f"{current_surface} compatibility baseline must declare one kind and ref"
            )
        reference = entry.get("ref")
        kind = entry.get("kind")
        if not isinstance(reference, str) or not reference:
            raise CompatibilityBaselineError(
                f"{current_surface} compatibility baseline ref must be a non-empty string"
            )
        references[current_surface] = reference

        if phase == "pre-publication":
            after_publication = manifest.get("afterPublication")
            if (
                not isinstance(after_publication, dict)
                or set(after_publication) != {"kind", "ref"}
                or after_publication != {"kind": "tag", "ref": release_tag}
            ):
                raise CompatibilityBaselineError(
                    "pre-publication metadata must name its release tag as the required next baseline"
                )
            if release_tag == "v0.1.0":
                expected_reference = (
                    INITIAL_BASELINE
                    if current_surface == "rust-api"
                    else INITIAL_PROTOCOL_BASELINE
                )
                if kind != "commit" or reference != expected_reference:
                    raise CompatibilityBaselineError(
                        f"the v0.1.0 pre-release {current_surface} baseline must use its reviewed initial commit"
                    )
                # These exact commits predate the deliberate pre-release squash onto the initial main
                # commit. Keep their identity pinned and fetchable without adding their history to
                # the user's two-commit release branch.
                _require_commit(root, reference, require_ancestor=False)
            else:
                if kind != "tag":
                    raise CompatibilityBaselineError(
                        "releases after v0.1.0 must use an explicit published tag baseline"
                    )
                baseline_version = _require_tag(root, reference)
                if baseline_version >= release_version:
                    raise CompatibilityBaselineError(
                        "the baseline tag must be older than the release being prepared"
                    )
        elif phase == "published":
            if kind != "tag" or reference != release_tag or manifest.get("afterPublication") is not None:
                raise CompatibilityBaselineError(
                    "published metadata must use its release tag and clear afterPublication"
                )
            _require_tag(root, reference)
        else:
            raise CompatibilityBaselineError(
                "compatibility baseline phase must be pre-publication or published"
            )

    stored_reference = _baseline_reference_file(root)
    if stored_reference != references["rust-api"]:
        raise CompatibilityBaselineError(
            "api/semver-baseline.txt differs from the Rust API baseline in compatibility-baseline.json"
        )
    if for_release_tag is not None:
        _stable_version(for_release_tag, label="release tag")
        if phase != "pre-publication" or release_tag != for_release_tag:
            raise CompatibilityBaselineError(
                "release tag does not match the pre-publication compatibility baseline manifest"
            )
    return references[surface]


def compatibility_phase(repository_root: Path = ROOT) -> str:
    """Return the validated compatibility phase recorded in the versioned manifest."""
    validate_baseline(repository_root)
    return str(_load_manifest(repository_root.resolve())["phase"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--for-release-tag",
        help="also require a matching pre-publication baseline for this release tag",
    )
    parser.add_argument(
        "--surface",
        choices=tuple(SURFACES),
        default="rust-api",
        help="select the Rust API or protobuf baseline (default: rust-api)",
    )
    parser.add_argument(
        "--phase",
        action="store_true",
        help="print the validated compatibility phase instead of the reference",
    )
    arguments = parser.parse_args()
    try:
        if arguments.phase and arguments.for_release_tag is not None:
            raise CompatibilityBaselineError("--phase cannot be combined with --for-release-tag")
        if arguments.phase and arguments.surface != "rust-api":
            raise CompatibilityBaselineError("--phase cannot be combined with --surface")
        if arguments.phase:
            print(compatibility_phase())
        else:
            print(
                validate_baseline(
                    surface=arguments.surface,
                    for_release_tag=arguments.for_release_tag,
                )
            )
    except (CompatibilityBaselineError, OSError, subprocess.SubprocessError) as error:
        print(f"compatibility baseline error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
