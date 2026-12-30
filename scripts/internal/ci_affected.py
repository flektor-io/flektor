#!/usr/bin/env python3
"""Select Rust packages and CI lanes from changed paths and Cargo metadata."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Iterable, Mapping


ROOT = Path(__file__).resolve().parents[2]
GLOBAL_PATHS = {
    "Cargo.lock",
    "Cargo.toml",
    "rust-toolchain.toml",
    "sdk/metadata/ci/ci-matrix.json",
    "sdk/metadata/inventory/native-host-support.json",
    # The Rust and SDK jobs run these, so a change to them needs the jobs themselves.
    ".github/workflows/rust-quality.yml",
    ".github/workflows/sdk-quality.yml",
    "scripts/internal/artifact_sizes.py",
    "scripts/internal/check_coverage_threshold.py",
    "scripts/internal/check_first_release_scope.py",
    "scripts/internal/check_postgres_service_evidence.py",
    "scripts/internal/check_published_packages.py",
    "scripts/internal/ci_affected.py",
    "scripts/internal/ci_changed_sdks.py",
    "scripts/internal/auto_check.py",
    "scripts/internal/plan_change.py",
    "scripts/internal/disk_inventory.py",
    "scripts/internal/rust_toolchain.py",
    "scripts/internal/verify_quickstarts.py",
    "scripts/internal/wasm_size_report.py",
}
GLOBAL_PREFIXES = (
    ".cargo/",
    ".github/actions/",
    "contracts/",
    "scripts/config/",
    "scripts/conformance/",
    "scripts/fixtures/",
    "scripts/release/",
    "scripts/schemas/",
    "scripts/toolchain/",
)
# Everything else under these prefixes is repository policy and tooling. Its own tests and the
# repository guards cover it, so it does not select the Cargo workspace.
POLICY_PREFIXES = (".github/", "scripts/")
DOCUMENT_PATHS = {
    "AGENTS.md",
    "CONTRIBUTING.md",
    "README.md",
}
TYPESCRIPT_PREFIX = "sdk/typescript/"
PATH_ATTRIBUTE = re.compile(r'^\s*#\[path\s*=\s*"([^"]+)"\s*\]')
INLINE_MODULE_DECLARATION = re.compile(
    r"^\s*(?:(?:pub(?:\([^)]*\))?|unsafe)\s+)*mod\s+([A-Za-z_][A-Za-z_0-9]*)\s*\{"
)


@dataclass(frozen=True)
class SourceShare:
    prefix: str
    is_tree: bool
    includer_id: str

    def contains(self, path: str) -> bool:
        normalized = normalize_path(path)
        if self.is_tree:
            return normalized == self.prefix or normalized.startswith(f"{self.prefix}/")
        if normalized == self.prefix:
            return True
        prefix = Path(self.prefix)
        sibling_directory = (prefix.parent / prefix.stem).as_posix()
        return normalized.startswith(f"{sibling_directory}/")


class SourceShareDiscoveryError(RuntimeError):
    """Raised when source-sharing discovery cannot safely map a #[path] attribute."""


def rust_brace_deltas(lines: Iterable[str]) -> tuple[int, ...]:
    deltas: list[int] = []
    block_comment_depth = 0
    raw_string_closing: str | None = None
    normal_string = False
    for line in lines:
        delta = 0
        index = 0
        while index < len(line):
            if raw_string_closing is not None:
                closing_index = line.find(raw_string_closing, index)
                if closing_index < 0:
                    break
                index = closing_index + len(raw_string_closing)
                raw_string_closing = None
                continue
            if block_comment_depth:
                if line.startswith("/*", index):
                    block_comment_depth += 1
                    index += 2
                elif line.startswith("*/", index):
                    block_comment_depth -= 1
                    index += 2
                else:
                    index += 1
                continue
            if normal_string:
                if line[index] == "\\":
                    index += 2
                elif line[index] == '"':
                    normal_string = False
                    index += 1
                else:
                    index += 1
                continue
            if line.startswith("//", index):
                break
            if line.startswith("/*", index):
                block_comment_depth = 1
                index += 2
                continue
            raw_match = re.match(r'(?:b|c)?r(#+)?"', line[index:])
            if raw_match is not None and (
                index == 0 or not (line[index - 1].isalnum() or line[index - 1] == "_")
            ):
                raw_string_closing = '"' + (raw_match.group(1) or "")
                closing_index = line.find(raw_string_closing, index + raw_match.end())
                if closing_index < 0:
                    break
                index = closing_index + len(raw_string_closing)
                raw_string_closing = None
                continue
            if line[index] == '"':
                normal_string = True
                index += 1
                continue
            char_match = re.match(r"'(?:\\.|[^'\\])'", line[index:])
            if char_match is not None:
                index += char_match.end()
                continue
            if line[index] == "{":
                delta += 1
            elif line[index] == "}":
                delta -= 1
            index += 1
        deltas.append(delta)
    return tuple(deltas)


def enclosing_inline_module(lines: list[str], line_number: int) -> str | None:
    for candidate_index in range(line_number - 1, -1, -1):
        match = INLINE_MODULE_DECLARATION.match(lines[candidate_index])
        if match is None:
            continue
        depth = 0
        for delta in rust_brace_deltas(lines[candidate_index:line_number]):
            depth += delta
            if depth <= 0:
                break
        if depth > 0:
            return match.group(1)
    return None


def discover_source_shares(graph_roots: Mapping[str, str], root: Path) -> tuple[SourceShare, ...]:
    root_path = root.resolve()
    absolute_roots = {
        package_id: (root_path / package_root).resolve()
        for package_id, package_root in graph_roots.items()
    }
    source_files: set[Path] = set()
    excluded_directories = {"target", "node_modules", ".git"}
    scan_roots: list[Path] = []
    for package_root in sorted(set(absolute_roots.values()), key=lambda path: len(path.parts)):
        if not package_root.is_dir():
            raise ValueError(f"workspace package root does not exist: {package_root}")
        if any(package_root.is_relative_to(scan_root) for scan_root in scan_roots):
            continue
        scan_roots.append(package_root)

    for package_root in scan_roots:
        for source_file in package_root.rglob("*.rs"):
            try:
                relative = source_file.relative_to(root_path)
            except ValueError:
                continue
            if excluded_directories.intersection(relative.parts):
                continue
            if source_file.is_file():
                source_files.add(source_file)

    def package_for_file(path: Path) -> str | None:
        try:
            relative = path.relative_to(root_path).as_posix()
        except ValueError:
            return None
        owners = (
            (package_root.relative_to(root_path).as_posix(), package_id)
            for package_id, package_root in absolute_roots.items()
            if relative == package_root.relative_to(root_path).as_posix()
            or relative.startswith(f"{package_root.relative_to(root_path).as_posix()}/")
        )
        owner = max(owners, key=lambda item: len(item[0]), default=None)
        return None if owner is None else owner[1]

    shares: set[SourceShare] = set()
    for including_file in sorted(source_files):
        source = including_file.read_bytes()
        if b"#[path" not in source:
            continue
        including_file = including_file.resolve()
        including_id = package_for_file(including_file)
        if including_id is None:
            raise ValueError(f"including #[path] file is outside workspace package roots: {including_file}")
        lines = source.decode("utf-8").splitlines()
        in_parse_quote = False
        raw_string_closing: str | None = None
        for line_number, line in enumerate(lines):
            if raw_string_closing is not None:
                if raw_string_closing in line:
                    raw_string_closing = None
                continue
            raw_string_start = re.search(r'(?<![A-Za-z_0-9])(?:b|c)?r(#+)?"', line)
            if raw_string_start is not None:
                raw_string_closing = '"' + (raw_string_start.group(1) or "")
                if raw_string_closing in line[raw_string_start.end() :]:
                    raw_string_closing = None
                continue
            if "syn::parse_quote!(" in line:
                in_parse_quote = True
            if in_parse_quote:
                if line.strip() == ");":
                    in_parse_quote = False
                continue
            match = PATH_ATTRIBUTE.match(line)
            if match is None:
                continue

            reference = match.group(1)
            direct_target = including_file.parent / reference
            candidates = [direct_target]
            if line[: len(line) - len(line.lstrip())]:
                inline_module = enclosing_inline_module(lines, line_number)
                if inline_module is not None:
                    inline_target = including_file.parent / inline_module / reference
                    candidates.insert(0, inline_target)

            target = None
            for candidate in candidates:
                normalized_candidate = Path(os.path.abspath(candidate))
                if normalized_candidate.is_file():
                    target = normalized_candidate.resolve()
                    break
            if target is None:
                raise ValueError(
                    f'unresolved #[path] "{reference}" at {including_file}:{line_number + 1}'
                )
            target_id = package_for_file(target)
            if target_id is None:
                raise ValueError(
                    f'unresolved #[path] "{reference}" at {including_file}:{line_number + 1}: '
                    "target is outside workspace package roots"
                )
            if target_id == including_id:
                continue

            relative_target = target.relative_to(root_path).as_posix()
            if target.name in {"mod.rs", "lib.rs"}:
                shares.add(SourceShare(relative_target.rsplit("/", maxsplit=1)[0], True, including_id))
            else:
                shares.add(SourceShare(relative_target, False, including_id))

    return tuple(sorted(shares, key=lambda share: (share.prefix, share.includer_id, share.is_tree)))


def normalize_path(path: str) -> str:
    normalized = path.replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def read_changed_paths(base: str, head: str) -> tuple[str, ...]:
    if not base or set(base) == {"0"} or not head:
        return ()
    result = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", base, head],
        cwd=ROOT,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        message = result.stderr.decode(errors="replace").strip()
        print(f"Unable to inspect changed paths; selecting the full suite: {message}", file=sys.stderr)
        return ()
    return tuple(
        normalize_path(path.decode(errors="surrogateescape"))
        for path in result.stdout.split(b"\0")
        if path
    )


@dataclass(frozen=True)
class CargoGraph:
    names_by_id: dict[str, str]
    roots_by_id: dict[str, str]
    ids_by_name: dict[str, str]
    reverse_dependencies: dict[str, frozenset[str]]
    source_shares: tuple[SourceShare, ...] = ()
    target_kinds_by_id: dict[str, frozenset[str]] | None = None

    @classmethod
    def from_metadata(
        cls,
        metadata: dict[str, object],
        root: Path = ROOT,
        source_shares: tuple[SourceShare, ...] = (),
    ) -> CargoGraph:
        workspace_members = set(metadata.get("workspace_members", []))
        packages = metadata.get("packages", [])
        resolve = metadata.get("resolve")
        if not workspace_members or not isinstance(packages, list) or not isinstance(resolve, dict):
            raise ValueError("Cargo metadata must include workspace packages and a resolved graph")

        names_by_id: dict[str, str] = {}
        roots_by_id: dict[str, str] = {}
        ids_by_name: dict[str, str] = {}
        target_kinds_by_id: dict[str, frozenset[str]] = {}
        root_path = root.resolve()
        for package in packages:
            if not isinstance(package, dict):
                continue
            package_id = package.get("id")
            name = package.get("name")
            manifest_path = package.get("manifest_path")
            if package_id not in workspace_members or not isinstance(name, str) or not isinstance(manifest_path, str):
                continue
            manifest = Path(manifest_path).resolve()
            try:
                package_root = manifest.parent.relative_to(root_path).as_posix()
            except ValueError as error:
                raise ValueError(f"workspace package is outside the repository: {manifest}") from error
            if name in ids_by_name:
                raise ValueError(f"workspace package names must be unique: {name}")
            names_by_id[package_id] = name
            roots_by_id[package_id] = package_root
            ids_by_name[name] = package_id
            targets = package.get("targets", [])
            kinds = {
                kind
                for target in targets
                if isinstance(target, dict)
                for kind in target.get("kind", [])
                if isinstance(kind, str)
            } if isinstance(targets, list) else set()
            target_kinds_by_id[package_id] = frozenset(kinds)

        reverse: dict[str, set[str]] = {package_id: set() for package_id in names_by_id}
        nodes = resolve.get("nodes", [])
        if not isinstance(nodes, list):
            raise ValueError("Cargo metadata resolve.nodes must be an array")
        for node in nodes:
            if not isinstance(node, dict):
                continue
            dependent_id = node.get("id")
            if dependent_id not in reverse:
                continue
            dependencies = node.get("deps", [])
            if not isinstance(dependencies, list):
                raise ValueError("Cargo metadata node dependencies must be an array")
            for dependency in dependencies:
                if not isinstance(dependency, dict):
                    continue
                dependency_id = dependency.get("pkg")
                if dependency_id in reverse:
                    reverse[dependency_id].add(dependent_id)

        if set(names_by_id) != workspace_members:
            raise ValueError("Cargo metadata omitted one or more workspace package manifests")
        return cls(
            names_by_id=names_by_id,
            roots_by_id=roots_by_id,
            ids_by_name=ids_by_name,
            reverse_dependencies={key: frozenset(value) for key, value in reverse.items()},
            source_shares=source_shares,
            target_kinds_by_id=target_kinds_by_id,
        )

    @classmethod
    def from_workspace(cls, root: Path = ROOT) -> CargoGraph:
        result = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--locked"],
            cwd=root,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if result.returncode != 0:
            message = result.stderr.decode(errors="replace").strip()
            raise RuntimeError(f"cargo metadata failed: {message}")
        graph = cls.from_metadata(json.loads(result.stdout), root)
        try:
            source_shares = discover_source_shares(graph.roots_by_id, root)
        except Exception as error:
            raise SourceShareDiscoveryError(str(error)) from error
        return replace(graph, source_shares=source_shares)

    def package_for_path(self, path: str) -> str | None:
        owners = (
            (package_root, package_id)
            for package_id, package_root in self.roots_by_id.items()
            if path == package_root or path.startswith(f"{package_root}/")
        )
        owner = max(owners, key=lambda item: len(item[0]), default=None)
        return None if owner is None else owner[1]

    def dependents_of(self, package_ids: Iterable[str]) -> frozenset[str]:
        affected = set(package_ids)
        pending = list(affected)
        while pending:
            dependency = pending.pop()
            for dependent in self.reverse_dependencies.get(dependency, ()):
                if dependent not in affected:
                    affected.add(dependent)
                    pending.append(dependent)
        return frozenset(affected)

    def package_names(self, package_ids: Iterable[str]) -> tuple[str, ...]:
        return tuple(sorted(self.names_by_id[package_id] for package_id in package_ids))

    def has_library(self, package_name: str) -> bool:
        package_id = self.ids_by_name.get(package_name)
        if package_id is None:
            return False
        targets = self.target_kinds_by_id or {}
        return bool(
            {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}
            & targets.get(package_id, frozenset())
        )


def is_global_path(path: str, global_paths: Iterable[str] = GLOBAL_PATHS) -> bool:
    """Whether a changed path can alter how every package is built or validated."""
    if path in global_paths or path.startswith(GLOBAL_PREFIXES):
        return True
    # Shell helpers are the implementation of the validation suites.
    return path.startswith("scripts/") and not path.startswith("scripts/tests/") and path.endswith(".sh")


def is_policy_path(path: str) -> bool:
    return path.startswith(POLICY_PREFIXES)


@dataclass(frozen=True)
class AffectedSelection:
    changed_paths: tuple[str, ...]
    changed_packages: tuple[str, ...]
    packages: tuple[str, ...]
    full_suite: bool
    docs_changed: bool
    typescript_changed: bool
    reason: str | None = None
    source_shares: tuple[SourceShare, ...] = ()

    @property
    def policy_changed(self) -> bool:
        """Whether the repository policy lane has to run, with or without the full suite."""
        return not self.changed_paths or any(
            is_policy_path(path) and not path.endswith(".md") for path in self.changed_paths
        )

    @classmethod
    def full(
        cls,
        graph: CargoGraph | None,
        paths: Iterable[str],
        reason: str,
    ) -> AffectedSelection:
        normalized = tuple(normalize_path(path) for path in paths)
        packages = () if graph is None else graph.package_names(graph.names_by_id)
        return cls(
            normalized,
            (),
            packages,
            True,
            bool(normalized),
            True,
            reason,
        )

    @classmethod
    def from_paths(
        cls,
        paths: Iterable[str],
        graph: CargoGraph,
        force_full: bool = False,
    ) -> AffectedSelection:
        normalized = tuple(normalize_path(path) for path in paths)
        if force_full:
            return cls.full(graph, normalized, "full suite was requested")
        if not normalized:
            return cls.full(graph, (), "changed paths are unavailable")

        changed_ids: set[str] = set()
        matched_shares: set[SourceShare] = set()
        docs_changed = False
        typescript_changed = False
        for path in normalized:
            if path.startswith("docs/") or path in DOCUMENT_PATHS or path.endswith(".md"):
                docs_changed = True
                continue

            if is_global_path(path):
                return cls.full(graph, normalized, f"global path changed: {path}")
            if is_policy_path(path):
                continue

            package_id = graph.package_for_path(path)
            if package_id is not None:
                changed_ids.add(package_id)
                matching_shares = tuple(share for share in graph.source_shares if share.contains(path))
                matched_shares.update(matching_shares)
                changed_ids.update(share.includer_id for share in matching_shares)
                continue

            if path.startswith(TYPESCRIPT_PREFIX):
                typescript_changed = True
                continue

            return cls.full(graph, normalized, f"unmapped path changed: {path}")

        closure = graph.dependents_of(changed_ids)
        return cls(
            changed_paths=normalized,
            changed_packages=graph.package_names(changed_ids),
            packages=graph.package_names(closure),
            full_suite=False,
            docs_changed=docs_changed,
            typescript_changed=typescript_changed,
            source_shares=tuple(
                sorted(matched_shares, key=lambda share: (share.prefix, share.includer_id, share.is_tree))
            ),
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="base Git revision")
    parser.add_argument("--head", required=True, help="head Git revision")
    parser.add_argument("--force-full", action="store_true", help="select the full repository suite")
    args = parser.parse_args()

    paths = read_changed_paths(args.base, args.head)
    try:
        graph = CargoGraph.from_workspace()
    except SourceShareDiscoveryError as error:
        selection = AffectedSelection.full(None, paths, f"source-sharing discovery failed: {error}")
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
        selection = AffectedSelection.full(None, paths, f"Cargo graph unavailable: {error}")
    else:
        selection = AffectedSelection.from_paths(paths, graph, args.force_full)

    if selection.reason:
        print(f"CI selection: {selection.reason}", file=sys.stderr)
    print(
        json.dumps(
            {
                "full_suite": selection.full_suite,
                "packages": list(selection.packages),
                "changed_packages": list(selection.changed_packages),
                "docs": selection.docs_changed,
                "policy": selection.policy_changed,
                "docs_only": selection.docs_changed
                and not selection.packages
                and not selection.typescript_changed,
                "typescript": selection.typescript_changed,
                "reason": selection.reason,
                "source_shares": [
                    {"prefix": share.prefix, "includer": share.includer_id}
                    for share in sorted(
                        selection.source_shares, key=lambda share: (share.prefix, share.includer_id)
                    )
                ],
            },
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
