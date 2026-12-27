#!/usr/bin/env python3
"""Select SDK CI lanes safely and derive their tool versions from one matrix."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Iterable

from ci_affected import (
    AffectedSelection,
    CargoGraph,
    DOCUMENT_PATHS,
    GLOBAL_PATHS,
    ROOT,
    is_global_path,
    is_policy_path,
    read_changed_paths,
)

SDK_NAMES = ("typescript",)
VERSION_NAMES = ("minimum", "current")
GLOBAL_PATHS = {
    *GLOBAL_PATHS,
    "sdk/metadata/ci/ci-matrix.json",
    "sdk/metadata/inventory/native-host-support.json",
    "scripts/release/package_native_hosts.py",
}
# Alpine smokes are slow, so a pull request runs them only when it changes how they are built.
MUSL_PACKAGING_PATHS = (
    ".github/workflows/sdk-quality.yml",
    "scripts/release/",
    "scripts/tests/run_musl_sdk_smoke.sh",
    "sdk/metadata/inventory/native-host-support.json",
    "sdk/typescript/packages/runtime-",
)
RUST_SOURCE_PREFIXES = (
    "apps/",
    "connectors/",
    "engine/",
    "extensions/",
    "hosting/",
    "infrastructure/",
    "plugins/",
    "sdk/rust/",
    "transport/",
)
VERSION_PATTERN = re.compile(r"^[0-9]+(?:\.[0-9]+){0,2}(?:\+[0-9]+)?$")


class ChangedPaths:
    """Resolve changed repository paths to SDK lanes without unsafe narrow skips."""

    def __init__(self, paths: Iterable[str]) -> None:
        self.paths = tuple(path.replace("\\", "/") for path in paths)

    def affected_sdks(self) -> tuple[str, ...]:
        if not self.paths:
            return SDK_NAMES

        affected: set[str] = set()
        for path in self.paths:
            if path.startswith("docs/") or path in DOCUMENT_PATHS or path.endswith(".md"):
                continue
            if is_global_path(path, GLOBAL_PATHS):
                return SDK_NAMES
            if is_policy_path(path):
                continue

            sdk = self._sdk_for_path(path)
            if sdk is not None:
                affected.add(sdk)
                continue
            if path.startswith(RUST_SOURCE_PREFIXES):
                continue
            return SDK_NAMES

        return tuple(sdk for sdk in SDK_NAMES if sdk in affected)

    def affects(self, prefixes: tuple[str, ...]) -> bool:
        return not self.paths or any(path.startswith(prefixes) for path in self.paths)

    @staticmethod
    def _sdk_for_path(path: str) -> str | None:
        for sdk in SDK_NAMES:
            if path.startswith(f"sdk/{sdk}/"):
                return sdk
        return None

    @classmethod
    def from_revisions(cls, base: str, head: str) -> ChangedPaths:
        """Read a NUL-delimited Git diff, failing open to all SDK lanes."""
        return cls(read_changed_paths(base, head))


class SdkCiMatrix:
    """Build GitHub Actions matrices from the repository's version source."""

    def __init__(self, values: dict[str, object]) -> None:
        if set(values) != set(SDK_NAMES):
            raise ValueError("CI matrix must define the TypeScript SDK")
        self.values = values

    @classmethod
    def read(cls, path: Path) -> SdkCiMatrix:
        values = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(values, dict):
            raise ValueError("CI matrix root must be a JSON object")
        return cls(values)

    def jobs_for(self, sdk: str) -> list[dict[str, str]]:
        sdk_values = self.values[sdk]
        if not isinstance(sdk_values, dict):
            raise ValueError(f"CI matrix entry must be an object: {sdk}")

        jobs = []
        for version_name in VERSION_NAMES:
            version_values = sdk_values[version_name]
            if sdk == "typescript":
                if not isinstance(version_values, dict):
                    raise ValueError(f"{sdk} {version_name} entry must be an object")
                fields = {name: str(value) for name, value in version_values.items()}
            jobs.append({"version": version_name, **fields})
        return jobs

    def consumer_smokes(self, affected_sdks: tuple[str, ...]) -> list[dict[str, str]]:
        smokes = []
        if affected_sdks == SDK_NAMES:
            smokes.append({"sdk": "rust"})
        if "typescript" in affected_sdks:
            current = self.jobs_for("typescript")[1]
            smokes.append({"sdk": "typescript", **{key: value for key, value in current.items() if key != "version"}})
        return smokes

    def action_outputs(
        self,
        changed_paths: ChangedPaths,
        selection: AffectedSelection,
        force_full: bool = False,
    ) -> dict[str, object]:
        affected = set(changed_paths.affected_sdks())
        if selection.full_suite:
            affected.update(SDK_NAMES)
        if "flektor-app-loopback" in selection.packages:
            affected.add("typescript")
        affected_sdks = tuple(sdk for sdk in SDK_NAMES if sdk in affected)

        consumer_smokes = []
        if selection.full_suite or "flektor-sdk" in selection.packages:
            consumer_smokes.append({"sdk": "rust"})
        if "typescript" in affected_sdks:
            consumer_smokes.extend(
                {"sdk": "typescript", **{key: value for key, value in job.items() if key != "version"}}
                for job in self.jobs_for("typescript")
            )

        run_quickstarts = bool(
            selection.full_suite
            or "flektor-sdk" in selection.packages
            or "typescript" in affected_sdks
        )
        support = json.loads(
            (ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        musl_smokes = [
            {"target": target["triple"], "runner": target["runner"]}
            for target in support["targets"]
            if target["abi"] == "musl"
        ] if run_quickstarts and (
            force_full or changed_paths.affects(MUSL_PACKAGING_PATHS)
        ) else []
        return {
            "sdks": list(affected_sdks),
            "cargo_packages": list(selection.packages),
            "full_suite": selection.full_suite,
            "docs": selection.docs_changed,
            "docs_only": selection.docs_changed
            and not selection.packages
            and "typescript" not in affected_sdks,
            "quickstarts": run_quickstarts,
            "matrices": {"typescript": {"include": self.jobs_for("typescript")}},
            "consumer_smokes": {"include": consumer_smokes},
            "musl_smokes": {"include": musl_smokes},
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="base Git revision")
    parser.add_argument("--head", required=True, help="head Git revision")
    parser.add_argument(
        "--matrix",
        type=Path,
        default=ROOT / "sdk/metadata/ci/ci-matrix.json",
        help="SDK version matrix JSON path",
    )
    parser.add_argument("--force-full", action="store_true", help="select the full repository suite")
    args = parser.parse_args()

    paths = read_changed_paths(args.base, args.head)
    changed_paths = ChangedPaths(paths)
    try:
        graph = CargoGraph.from_workspace()
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
        selection = AffectedSelection.full(None, paths, f"Cargo graph unavailable: {error}")
    else:
        selection = AffectedSelection.from_paths(paths, graph, args.force_full)
    matrix = SdkCiMatrix.read(args.matrix)
    if selection.reason:
        print(f"CI selection: {selection.reason}", file=sys.stderr)
    print(
        json.dumps(
            matrix.action_outputs(
                changed_paths, selection, args.force_full
            ),
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
