#!/usr/bin/env python3
"""Validate the declared Rust owner-package dependency boundaries."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
RUST_ROOT = re.compile(r"\bcrate\s*::\s*(?:\{\s*)?([A-Za-z_][A-Za-z0-9_]*)")
RAW_PREFIX = re.compile(r'(?:br|r)(#*)"')
TEST_MODULE = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*(?:pub\s+)?mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{")
TEST_ONLY_USE = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*(?:pub\s+)?use\b[^;]*;")


@dataclass(frozen=True)
class DependencyEdge:
    source_owner: str
    target_owner: str
    source_path: str
    imported_root: str
    dependency_kind: str | None = None


class RustSource:
    """Masks comments and literals so import discovery only sees Rust tokens."""

    @staticmethod
    def mask_non_code(source: str) -> str:
        masked = list(source)
        index = 0
        length = len(source)
        while index < length:
            if source.startswith("//", index):
                end = source.find("\n", index)
                end = length if end < 0 else end
                RustSource._blank(masked, index, end)
                index = end
                continue
            if source.startswith("/*", index):
                start = index
                index += 2
                depth = 1
                while index < length and depth:
                    if source.startswith("/*", index):
                        depth += 1
                        index += 2
                    elif source.startswith("*/", index):
                        depth -= 1
                        index += 2
                    else:
                        index += 1
                RustSource._blank(masked, start, index)
                continue
            raw_prefix = RAW_PREFIX.match(source, index)
            if raw_prefix:
                start = index
                hashes = raw_prefix.group(1)
                index = raw_prefix.end()
                closing = '"' + hashes
                end = source.find(closing, index)
                index = length if end < 0 else end + len(closing)
                RustSource._blank(masked, start, index)
                continue
            prefix = next((item for item in ("b\"", "c\"", "\"") if source.startswith(item, index)), None)
            if prefix:
                start = index
                index += len(prefix)
                while index < length:
                    if source[index] == "\\":
                        index += 2
                    elif source[index] == '"':
                        index += 1
                        break
                    else:
                        index += 1
                RustSource._blank(masked, start, index)
                continue
            if source[index] == "'":
                quote_end = RustSource._character_end(source, index)
                if quote_end is not None:
                    RustSource._blank(masked, index, quote_end)
                    index = quote_end
                    continue
            index += 1
        return "".join(masked)

    @staticmethod
    def _character_end(source: str, start: int) -> int | None:
        index = start + 1
        if index >= len(source) or source[index] in "\r\n":
            return None
        if source[index] == "\\":
            index += 2
        else:
            index += 1
        return index + 1 if index < len(source) and source[index] == "'" else None

    @staticmethod
    def _blank(buffer: list[str], start: int, end: int) -> None:
        for index in range(start, end):
            if buffer[index] not in "\r\n":
                buffer[index] = " "

    @staticmethod
    def production_code(source: str) -> str:
        code = RustSource.mask_non_code(source)
        code = TEST_ONLY_USE.sub(lambda match: " " * len(match.group(0)), code)
        while True:
            match = TEST_MODULE.search(code)
            if match is None:
                return code
            opening = code.find("{", match.start(), match.end())
            depth = 1
            index = opening + 1
            while index < len(code) and depth:
                if code[index] == "{":
                    depth += 1
                elif code[index] == "}":
                    depth -= 1
                index += 1
            end = index
            code = code[:match.start()] + " " * (end - match.start()) + code[end:]

    @staticmethod
    def crate_roots(source: str) -> set[str]:
        roots = {match.group(1) for match in RUST_ROOT.finditer(source)}
        for match in re.finditer(r"\bcrate\s*::\s*\{", source):
            start = match.end()
            depth = 1
            index = start
            while index < len(source) and depth:
                if source[index] == "{":
                    depth += 1
                elif source[index] == "}":
                    depth -= 1
                index += 1
            body = source[start : index - 1]
            item_start = 0
            nested = 0
            for offset, character in enumerate(body):
                if character == "{":
                    nested += 1
                elif character == "}":
                    nested -= 1
                elif character == "," and nested == 0:
                    root = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)", body[item_start:offset])
                    if root:
                        roots.add(root.group(1))
                    item_start = offset + 1
            root = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)", body[item_start:])
            if root:
                roots.add(root.group(1))
        return roots


class LayerRules:
    """Load owner mappings and evaluate module and Cargo dependency edges."""

    def __init__(self, root: Path, document: dict) -> None:
        self.root = root
        self.layers = document.get("layers", {})
        self.groups = document.get("groups", {})
        self.module_roots = document.get("module_roots", {})
        self.exceptions = document.get("exceptions", {})
        self._paths = sorted(
            (
                (Path(path).as_posix().rstrip("/"), owner)
                for owner, layer in self.layers.items()
                for path in layer.get("source_paths", [])
            ),
            key=lambda entry: len(entry[0]),
            reverse=True,
        )
        self._package_paths = sorted(
            (
                (Path(path).as_posix().rstrip("/"), owner)
                for owner, layer in self.layers.items()
                for path in layer.get("package_paths", [])
            ),
            key=lambda entry: len(entry[0]),
            reverse=True,
        )

    @classmethod
    def load(cls, root: Path = REPOSITORY_ROOT) -> LayerRules:
        config = root / "architecture" / "layers.toml"
        with config.open("rb") as source:
            return cls(root, tomllib.load(source))

    def owner_for_path(self, path: str | Path) -> str | None:
        relative = Path(path).as_posix()
        for prefix, owner in self._paths:
            if relative == prefix or relative.startswith(prefix + "/"):
                return owner
        return None

    def owner_for_package(self, path: str | Path) -> str | None:
        relative = Path(path).as_posix().rstrip("/") or "."
        for prefix, owner in self._package_paths:
            if relative == prefix or relative.startswith(prefix + "/"):
                return owner
        return None

    def module_edges(self, sources: dict[str, str]) -> list[DependencyEdge]:
        edges: set[DependencyEdge] = set()
        roots = self.module_roots
        for relative, source in sorted(sources.items()):
            source_path = Path(relative)
            if "tests" in source_path.parts or source_path.stem.endswith("_tests"):
                continue
            source_owner = self.owner_for_path(relative)
            if source_owner is None:
                continue
            code = RustSource.production_code(source)
            for imported_root in RustSource.crate_roots(code):
                target_owners = roots.get(imported_root)
                if isinstance(target_owners, str):
                    target_owners = (target_owners,)
                if not target_owners or source_owner in target_owners:
                    continue
                if len(target_owners) == 1:
                    target_owner = target_owners[0]
                    edges.add(DependencyEdge(source_owner, target_owner, relative, imported_root))
        return sorted(edges, key=lambda edge: (edge.source_owner, edge.target_owner, edge.source_path))

    def crate_edges(self, packages: list[dict]) -> list[DependencyEdge]:
        owners: dict[str, str] = {}
        errors: list[str] = []
        for package in packages:
            manifest = Path(package["manifest_path"]).resolve().parent.relative_to(self.root.resolve())
            owner = self.owner_for_package(manifest)
            if owner is None:
                errors.append(f"workspace package has no layer owner: {package['name']} ({manifest})")
            else:
                owners[package["name"]] = owner
        edges: set[DependencyEdge] = set()
        for package in packages:
            source_owner = owners.get(package["name"])
            if source_owner is None:
                continue
            for dependency in package.get("dependencies", []):
                target_owner = owners.get(dependency["name"])
                if target_owner and target_owner != source_owner:
                    manifest = Path(package["manifest_path"]).resolve().parent.relative_to(self.root.resolve())
                    edges.add(
                        DependencyEdge(
                            source_owner,
                            target_owner,
                            manifest.as_posix(),
                            dependency["name"],
                            dependency.get("kind"),
                        )
                    )
        self._package_owner_errors = errors
        return sorted(edges, key=lambda edge: (edge.source_owner, edge.target_owner, edge.source_path))

    def check(
        self,
        module_sources: dict[str, str] | None = None,
        packages: list[dict] | None = None,
    ) -> list[str]:
        edges: list[DependencyEdge] = []
        if module_sources is not None:
            edges.extend(self.module_edges(module_sources))
        if packages is not None:
            edges.extend(self.crate_edges(packages))
        errors = list(getattr(self, "_package_owner_errors", []))
        used_exceptions: set[str] = set()
        for edge in edges:
            allowed = set(self.layers.get(edge.source_owner, {}).get("may_depend_on", []))
            for group_name, members in self.groups.items():
                if group_name in allowed:
                    allowed.update(members)
            if edge.target_owner in allowed:
                continue
            exception_id = next(
                (
                    key
                    for key, rule in self.exceptions.items()
                    if rule.get("from") in (edge.source_owner, "*")
                    and rule.get("to") == edge.target_owner
                    and edge.source_path.startswith(rule["source_prefix"])
                    and (
                        "dependency_kind" not in rule
                        or rule["dependency_kind"] == edge.dependency_kind
                    )
                ),
                None,
            )
            if exception_id:
                used_exceptions.add(exception_id)
                continue
            errors.append(
                f"undeclared dependency {edge.source_owner} -> {edge.target_owner} "
                f"from {edge.source_path} ({edge.imported_root})"
            )
        for exception_id in sorted(set(self.exceptions) - used_exceptions):
            errors.append(f"unused architecture exception: {exception_id}")
        return errors

    def repository_sources(self) -> dict[str, str]:
        sources: dict[str, str] = {}
        for owner in self.layers.values():
            for source_dir in owner.get("source_paths", []):
                path = self.root / source_dir
                if path.is_file() and path.suffix == ".rs":
                    sources[path.relative_to(self.root).as_posix()] = path.read_text(encoding="utf-8")
                elif path.is_dir():
                    for rust_file in sorted(path.rglob("*.rs")):
                        sources[rust_file.relative_to(self.root).as_posix()] = rust_file.read_text(encoding="utf-8")
        return sources

    def workspace_packages(self) -> list[dict]:
        result = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        metadata = json.loads(result.stdout)
        workspace_members = set(metadata["workspace_members"])
        return [package for package in metadata["packages"] if package["id"] in workspace_members]


def main() -> int:
    try:
        rules = LayerRules.load()
        errors = rules.check(rules.repository_sources(), rules.workspace_packages())
    except (OSError, tomllib.TOMLDecodeError, subprocess.CalledProcessError) as error:
        print(f"architecture layer check failed: {error}", file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(f"architecture: {error}", file=sys.stderr)
        return 1
    print("Declared layer dependency checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
