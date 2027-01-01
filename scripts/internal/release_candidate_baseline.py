#!/usr/bin/env python3
"""Create and verify the provisional input freeze for the next minor release."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = Path("api/release-baselines/0.1.3.json")
RELEASE_MANIFESTS_PATH = "scripts/internal/release-manifests.json"
PUBLICATION_CATALOG_PATH = "plugins/manager/publication-catalog.json"
SOURCE_COMMIT = "6722ea565dadd7cf773d7387ad53fc74b1b909b8"
INPUT_GROUPS = (
    "rustApiSnapshots",
    "rustFeatureManifests",
    "typescriptPackageManifests",
    "typescriptDeclarationSnapshots",
    "versionedContracts",
    "releaseInventories",
)
OBJECT_ID = re.compile(r"^[0-9a-f]{40}$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")


class CandidateBaselineError(ValueError):
    """Raised when a provisional release baseline is incomplete or inconsistent."""


def _git(root: Path, *arguments: str) -> bytes:
    result = subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=False,
        capture_output=True,
    )
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise CandidateBaselineError(detail or f"git {' '.join(arguments)} failed")
    return result.stdout


def _source_paths(root: Path, commit: str) -> list[str]:
    return [
        raw.decode("utf-8")
        for raw in _git(root, "ls-tree", "-r", "--name-only", "-z", commit).split(b"\0")
        if raw
    ]


def _read_blob(root: Path, commit: str, path: str) -> bytes:
    return _git(root, "show", f"{commit}:{path}")


def _input_groups(paths: list[str]) -> dict[str, list[str]]:
    return {
        "rustApiSnapshots": [
            path for path in paths
            if path.startswith("api/public-api/") and path.endswith(".txt")
        ],
        "rustFeatureManifests": [
            path for path in paths if path.endswith("Cargo.toml")
        ],
        "typescriptPackageManifests": [
            path for path in paths
            if (
                path == "sdk/typescript/package.json"
                or path.startswith("sdk/typescript/packages/")
                and path.endswith("/package.json")
                and "/dist/" not in path
                or path.startswith("apps/cli/npm/")
                and path.endswith("/package.json")
            )
        ],
        "typescriptDeclarationSnapshots": [
            path for path in paths
            if path.startswith("sdk/typescript/api/typescript/") and path.endswith(".d.ts")
        ],
        "versionedContracts": [
            path for path in paths if path.startswith("contracts/1.0.0/")
        ],
        "releaseInventories": [
            path for path in paths
            if (
                path.startswith("sdk/metadata/inventory/") and path.endswith(".json")
                or path in {
                    "api/compatibility-baseline.json",
                    RELEASE_MANIFESTS_PATH,
                    PUBLICATION_CATALOG_PATH,
                }
            )
        ],
    }


def _digest_entries(groups: dict[str, list[dict[str, str]]]) -> str:
    rows = [
        {"group": group, "path": entry["path"], "sha256": entry["sha256"]}
        for group in INPUT_GROUPS
        for entry in groups[group]
    ]
    encoded = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _artifact_metadata(root: Path, commit: str, row: dict[str, Any]) -> dict[str, Any]:
    path = row.get("publishedPath") or row["path"]
    content = _read_blob(root, commit, path).decode("utf-8")
    if path.endswith(".json"):
        package = json.loads(content)
        version = package.get("version")
        features = None
        default_features = None
        exports = package.get("exports")
        optional_dependencies = package.get("optionalDependencies")
        entry_points = {
            key: package[key]
            for key in ("main", "module", "types", "bin", "typesVersions", "browser")
            if key in package
        }
        target_fields = {key: package[key] for key in ("os", "cpu", "libc") if key in package}
    else:
        package = tomllib.loads(content)
        version = package.get("package", {}).get("version")
        if isinstance(version, dict) and version.get("workspace") is True:
            workspace = tomllib.loads(_read_blob(root, commit, "Cargo.toml").decode("utf-8"))
            version = workspace.get("workspace", {}).get("package", {}).get("version")
        features = package.get("features", {})
        default_features = features.get("default", []) if isinstance(features, dict) else None
        exports = None
        optional_dependencies = None
        entry_points = None
        target_fields = None
    if not isinstance(version, str):
        raise CandidateBaselineError(f"release artifact manifest has no version: {path}")
    return {
        "ecosystem": row["ecosystem"],
        "name": row["artifact"],
        "version": version,
        "manifest": path,
        "manifestSha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
        "rustFeatures": features if isinstance(features, dict) else None,
        "rustDefaultFeatures": default_features,
        "npmExports": exports if isinstance(exports, dict) else None,
        "npmEntryPoints": entry_points,
        "npmTarget": target_fields,
        "npmOptionalDependencies": (
            optional_dependencies if isinstance(optional_dependencies, dict) else None
        ),
        "artifactSha256": None,
        "publicationState": "not-published",
    }


def _manifest_artifact_ids(manifest: dict[str, Any]) -> set[tuple[str, str, str]]:
    artifacts: set[tuple[str, str, str]] = set()
    for row in manifest.get("manifests", []):
        if not isinstance(row.get("artifact"), str):
            continue
        artifacts.add((row["ecosystem"], row["artifact"], row.get("publishedPath") or row["path"]))
    return artifacts


def _public_snapshot_entries(content: bytes, path: str) -> set[str]:
    try:
        text = content.decode("utf-8")
    except UnicodeError as error:
        raise CandidateBaselineError(f"public API snapshot is not UTF-8: {path}") from error
    return {line.strip() for line in text.splitlines() if line.strip()}


def _require_additive_snapshot(path: str, previous: bytes, current: bytes) -> None:
    removed = _public_snapshot_entries(previous, path) - _public_snapshot_entries(current, path)
    if removed:
        raise CandidateBaselineError(
            f"minor release removes {len(removed)} frozen public API declaration(s) from {path}"
        )


def _require_mapping_superset(path: str, previous: Any, current: Any) -> None:
    if not isinstance(previous, dict) or not isinstance(current, dict):
        raise CandidateBaselineError(f"release export map is not an object: {path}")
    for key, value in previous.items():
        if key not in current:
            raise CandidateBaselineError(f"minor release removes frozen export {path}.{key}")
        actual = current[key]
        if isinstance(value, dict):
            _require_mapping_superset(f"{path}.{key}", value, actual)
        elif actual != value:
            raise CandidateBaselineError(f"minor release changes frozen export {path}.{key}")


def _require_artifact_compatibility(
    root: Path,
    commit: str,
    artifacts: list[dict[str, Any]],
    current_root: Path,
) -> None:
    for artifact in artifacts:
        path = artifact["manifest"]
        try:
            previous_text = _read_blob(root, commit, path).decode("utf-8")
            current_text = (current_root / path).read_text(encoding="utf-8")
        except (OSError, UnicodeError) as error:
            raise CandidateBaselineError(f"release artifact manifest cannot be read: {path}") from error

        if artifact["ecosystem"] == "cargo":
            previous = tomllib.loads(previous_text)
            current = tomllib.loads(current_text)
            previous_features = previous.get("features", {})
            current_features = current.get("features", {})
            if not isinstance(previous_features, dict) or not isinstance(current_features, dict):
                raise CandidateBaselineError(f"Rust feature map is not an object: {path}")
            previous_defaults = previous_features.get("default", [])
            current_defaults = current_features.get("default", [])
            if not isinstance(previous_defaults, list) or not isinstance(current_defaults, list):
                raise CandidateBaselineError(f"Rust default feature map is not a list: {path}")
            if set(current_defaults) != set(previous_defaults):
                raise CandidateBaselineError(f"minor release changes Rust default features: {path}")
            for name, dependencies in previous_features.items():
                if name not in current_features:
                    raise CandidateBaselineError(f"minor release removes frozen Rust feature {path}:{name}")
                current_dependencies = current_features[name]
                if not isinstance(dependencies, list) or not isinstance(current_dependencies, list):
                    if current_dependencies != dependencies:
                        raise CandidateBaselineError(f"minor release changes frozen Rust feature {path}:{name}")
                elif not set(dependencies).issubset(current_dependencies):
                    raise CandidateBaselineError(f"minor release narrows frozen Rust feature {path}:{name}")
            continue

        previous = json.loads(previous_text)
        current = json.loads(current_text)
        previous_target = artifact.get("npmTarget")
        if not isinstance(previous_target, dict):
            raise CandidateBaselineError(f"npm target inventory is not an object: {path}")
        for key in ("os", "cpu", "libc"):
            old_value = previous_target.get(key)
            new_value = current.get(key)
            if old_value is None and new_value is not None:
                raise CandidateBaselineError(f"minor release narrows frozen npm target {path}.{key}")
            if isinstance(old_value, list):
                if not isinstance(new_value, list) or not set(old_value).issubset(new_value):
                    raise CandidateBaselineError(f"minor release removes frozen npm target {path}.{key}")
            elif old_value is not None and old_value != new_value:
                raise CandidateBaselineError(f"minor release changes frozen npm target {path}.{key}")
        previous_entry_points = artifact.get("npmEntryPoints")
        if not isinstance(previous_entry_points, dict):
            raise CandidateBaselineError(f"npm entry point inventory is not an object: {path}")
        for key, value in previous_entry_points.items():
            if current.get(key) != value:
                raise CandidateBaselineError(f"minor release changes frozen npm entry point {path}.{key}")
        previous_exports = previous.get("exports")
        if previous_exports is not None:
            _require_mapping_superset(f"{path}.exports", previous_exports, current.get("exports"))
        previous_optional = previous.get("optionalDependencies", {})
        current_optional = current.get("optionalDependencies", {})
        if not isinstance(previous_optional, dict) or not isinstance(current_optional, dict):
            raise CandidateBaselineError(f"optional dependency map is not an object: {path}")
        missing_optional = set(previous_optional) - set(current_optional)
        if missing_optional:
            raise CandidateBaselineError(
                f"minor release removes frozen optional dependencies from {path}: "
                + ", ".join(sorted(missing_optional))
            )


def create_manifest(root: Path, commit: str = SOURCE_COMMIT) -> dict[str, Any]:
    if not OBJECT_ID.fullmatch(commit):
        raise CandidateBaselineError("source commit must be a full lowercase Git object ID")
    paths = _source_paths(root, commit)
    groups = _input_groups(paths)
    entries: dict[str, list[dict[str, str]]] = {}
    for group in INPUT_GROUPS:
        if not groups[group]:
            raise CandidateBaselineError(f"release baseline has no inputs for {group}")
        entries[group] = [
            {
                "path": path,
                "sha256": hashlib.sha256(_read_blob(root, commit, path)).hexdigest(),
            }
            for path in groups[group]
        ]

    release_manifests = json.loads(
        _read_blob(root, commit, RELEASE_MANIFESTS_PATH).decode("utf-8")
    )
    artifacts = [
        _artifact_metadata(root, commit, row)
        for row in release_manifests["manifests"]
        if isinstance(row.get("artifact"), str)
    ]
    native_support = json.loads(
        _read_blob(root, commit, "sdk/metadata/inventory/native-host-support.json").decode("utf-8")
    )
    release_targets = [
        target["triple"]
        for target in native_support["targets"]
        if target.get("release", True) is True
    ]
    tree = _git(root, "rev-parse", f"{commit}^{{tree}}").decode("ascii").strip()
    return {
        "schemaVersion": 1,
        "releaseVersion": "0.2.0",
        "baselineVersion": "0.1.3",
        "baselineState": "provisional",
        "previousPublishedVersion": "0.1.2",
        "source": {
            "label": "main integration candidate for 0.1.3",
            "commit": commit,
            "gitTree": tree,
        },
        "inputGroups": entries,
        "inputDigest": f"sha256:{_digest_entries(entries)}",
        "releaseTargets": release_targets,
        "artifacts": artifacts,
    }


def validate_manifest(
    root: Path,
    manifest: dict[str, Any],
    current_root: Path | None = None,
) -> None:
    current_root = current_root or root
    required = {
        "schemaVersion",
        "releaseVersion",
        "baselineVersion",
        "baselineState",
        "previousPublishedVersion",
        "source",
        "inputGroups",
        "inputDigest",
        "releaseTargets",
        "artifacts",
    }
    if set(manifest) != required or manifest.get("schemaVersion") != 1:
        raise CandidateBaselineError("release candidate baseline has an unsupported shape")
    if (
        manifest.get("releaseVersion") != "0.2.0"
        or manifest.get("baselineVersion") != "0.1.3"
        or manifest.get("previousPublishedVersion") != "0.1.2"
        or manifest.get("baselineState") != "provisional"
    ):
        raise CandidateBaselineError("candidate release versions or publication state changed")
    try:
        active_baseline = json.loads(
            (root / "api/compatibility-baseline.json").read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise CandidateBaselineError(f"active compatibility baseline cannot be read: {error}") from error
    if (
        active_baseline.get("releaseTag") != "v0.1.3"
        or active_baseline.get("phase") != "pre-publication"
    ):
        raise CandidateBaselineError(
            "refresh the provisional 0.1.3 candidate record after the release baseline changes"
        )
    source = manifest.get("source")
    if (
        not isinstance(source, dict)
        or set(source) != {"label", "commit", "gitTree"}
        or source.get("label") != "main integration candidate for 0.1.3"
    ):
        raise CandidateBaselineError("provisional source identity is incomplete")
    commit = source.get("commit")
    tree = source.get("gitTree")
    if not isinstance(commit, str) or not OBJECT_ID.fullmatch(commit):
        raise CandidateBaselineError("provisional source must pin a full commit")
    if not isinstance(tree, str) or not OBJECT_ID.fullmatch(tree):
        raise CandidateBaselineError("provisional source must pin a full Git tree")
    _git(root, "cat-file", "-e", f"{commit}^{{commit}}")
    _git(root, "merge-base", "--is-ancestor", commit, "HEAD")
    actual_tree = _git(root, "rev-parse", f"{commit}^{{tree}}").decode("ascii").strip()
    if tree != actual_tree:
        raise CandidateBaselineError("provisional source tree does not match its commit")
    native_support = json.loads(
        _read_blob(root, commit, "sdk/metadata/inventory/native-host-support.json").decode("utf-8")
    )
    expected_targets = [
        target["triple"]
        for target in native_support["targets"]
        if target.get("release", True) is True
    ]
    if manifest.get("releaseTargets") != expected_targets:
        raise CandidateBaselineError("release target matrix differs from the pinned source")
    current_native_support = json.loads(
        (current_root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
    )
    current_targets = {
        target["triple"]
        for target in current_native_support["targets"]
        if target.get("release", True) is True
    }
    if not set(expected_targets).issubset(current_targets):
        raise CandidateBaselineError("minor release removes a frozen release target")

    groups = manifest.get("inputGroups")
    if not isinstance(groups, dict) or set(groups) != set(INPUT_GROUPS):
        raise CandidateBaselineError("release input groups do not match the supported surfaces")
    expected_paths = _input_groups(_source_paths(root, commit))
    seen: set[str] = set()
    for group in INPUT_GROUPS:
        rows = groups[group]
        if not isinstance(rows, list) or not rows:
            raise CandidateBaselineError(f"release baseline has no inputs for {group}")
        if [row.get("path") for row in rows if isinstance(row, dict)] != expected_paths[group]:
            raise CandidateBaselineError(f"release input inventory is incomplete or reordered: {group}")
        for row in rows:
            if not isinstance(row, dict) or set(row) != {"path", "sha256"}:
                raise CandidateBaselineError(f"invalid release input entry in {group}")
            path = row["path"]
            digest = row["sha256"]
            if not isinstance(path, str) or path in seen:
                raise CandidateBaselineError(f"duplicate or invalid release input path: {path}")
            if not isinstance(digest, str) or not SHA256.fullmatch(digest):
                raise CandidateBaselineError(f"invalid SHA-256 for release input: {path}")
            actual = hashlib.sha256(_read_blob(root, commit, path)).hexdigest()
            if actual != digest:
                raise CandidateBaselineError(f"release input changed at the provisional source: {path}")
            seen.add(path)

    for group in ("rustApiSnapshots", "typescriptDeclarationSnapshots"):
        for row in groups[group]:
            path = row["path"]
            try:
                current = (current_root / path).read_bytes()
            except OSError as error:
                raise CandidateBaselineError(f"current public API snapshot cannot be read: {path}") from error
            _require_additive_snapshot(path, _read_blob(root, commit, path), current)

    expected_digest = f"sha256:{_digest_entries(groups)}"
    if manifest.get("inputDigest") != expected_digest:
        raise CandidateBaselineError("full release input digest does not match its file inventory")

    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise CandidateBaselineError("candidate artifact inventory is empty")
    names: set[tuple[str, str]] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise CandidateBaselineError("candidate artifact entry must be an object")
        if artifact.get("publicationState") != "not-published" or artifact.get("artifactSha256") is not None:
            raise CandidateBaselineError(
                "an unpublished candidate must not claim a registry artifact digest"
            )
        key = (artifact.get("ecosystem"), artifact.get("name"))
        if key in names:
            raise CandidateBaselineError(f"duplicate candidate artifact: {key}")
        names.add(key)
        manifest_path = artifact.get("manifest")
        if manifest_path not in seen:
            raise CandidateBaselineError(f"artifact manifest is not pinned: {manifest_path}")

    source_manifests = json.loads(
        _read_blob(root, commit, RELEASE_MANIFESTS_PATH).decode("utf-8")
    )
    expected_artifacts = [
        _artifact_metadata(root, commit, row)
        for row in source_manifests["manifests"]
        if isinstance(row.get("artifact"), str)
    ]
    if artifacts != expected_artifacts:
        raise CandidateBaselineError("candidate artifact inventory differs from its pinned release manifests")

    current_release_manifests = json.loads(
        (current_root / RELEASE_MANIFESTS_PATH).read_text(encoding="utf-8")
    )
    previous_artifacts = {
        (artifact["ecosystem"], artifact["name"], artifact["manifest"])
        for artifact in artifacts
    }
    missing_artifacts = previous_artifacts - _manifest_artifact_ids(current_release_manifests)
    if missing_artifacts:
        ecosystem, name, path = sorted(missing_artifacts)[0]
        raise CandidateBaselineError(
            f"minor release removes frozen artifact {ecosystem}:{name} ({path})"
        )
    _require_artifact_compatibility(root, commit, artifacts, current_root)


def load_manifest(root: Path) -> dict[str, Any]:
    try:
        value = json.loads((root / BASELINE_PATH).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise CandidateBaselineError(f"release candidate baseline cannot be read: {error}") from error
    if not isinstance(value, dict):
        raise CandidateBaselineError("release candidate baseline must be a JSON object")
    return value


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="write the initial pinned candidate record")
    parser.add_argument("--source-commit", default=SOURCE_COMMIT)
    arguments = parser.parse_args()
    try:
        if arguments.write:
            manifest = create_manifest(ROOT, arguments.source_commit)
            (ROOT / BASELINE_PATH).parent.mkdir(parents=True, exist_ok=True)
            (ROOT / BASELINE_PATH).write_text(
                json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            print(f"Wrote {BASELINE_PATH}")
        else:
            validate_manifest(ROOT, load_manifest(ROOT))
            print(f"Validated {BASELINE_PATH}")
    except (CandidateBaselineError, OSError, UnicodeError, subprocess.SubprocessError) as error:
        print(f"release candidate baseline error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
