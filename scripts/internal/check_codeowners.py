#!/usr/bin/env python3
"""Check CODEOWNERS coverage against tracked directories and architecture layers."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
LAYER_SECTION = re.compile(r"(?ms)^\[layers\.([^\]]+)\]\s*$([\s\S]*?)(?=^\[|\Z)")
PACKAGE_PATHS = re.compile(r"(?ms)^package_paths\s*=\s*\[(.*?)\]")
QUOTED_PATH = re.compile(r'"([^"\\]+)"')


@dataclass(frozen=True)
class CodeownersRule:
    pattern: str
    owners: tuple[str, ...]

    @property
    def repository_path(self) -> str:
        return self.pattern.lstrip("/").rstrip("/")


class CodeownersChecker:
    def __init__(
        self,
        root: Path,
        rules: list[CodeownersRule],
        tracked_files: list[str],
        layer_paths: dict[str, list[str]],
    ) -> None:
        self.root = root
        self.rules = rules
        self.tracked_files = tracked_files
        self.layer_paths = layer_paths

    @classmethod
    def load(cls, root: Path = REPOSITORY_ROOT) -> CodeownersChecker:
        codeowners_path = root / ".github/CODEOWNERS"
        rules = cls._parse_rules(codeowners_path.read_text(encoding="utf-8"))
        tracked_files = cls._tracked_files(root)
        layer_paths = cls._load_layer_paths(root / "architecture/layers.toml")
        return cls(root, rules, tracked_files, layer_paths)

    @staticmethod
    def _parse_rules(source: str) -> list[CodeownersRule]:
        rules = []
        for line in source.splitlines():
            tokens = line.split()
            if not tokens or tokens[0].startswith("#"):
                continue
            rules.append(CodeownersRule(tokens[0], tuple(tokens[1:])))
        return rules

    @staticmethod
    def _tracked_files(root: Path) -> list[str]:
        result = subprocess.run(
            ["git", "ls-files", "--cached"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        return [path for path in result.stdout.splitlines() if path]

    @staticmethod
    def _load_layer_paths(path: Path) -> dict[str, list[str]]:
        source = path.read_text(encoding="utf-8")
        layers: dict[str, list[str]] = {}
        for section in LAYER_SECTION.finditer(source):
            owner, body = section.groups()
            package_paths = PACKAGE_PATHS.search(body)
            if package_paths is None:
                continue
            layers[owner] = QUOTED_PATH.findall(package_paths.group(1))
        return layers

    def uncovered_paths(self) -> list[str]:
        explicit_paths = {
            rule.repository_path
            for rule in self.rules
            if rule.repository_path and not self._has_wildcard(rule.repository_path)
        }
        required_paths = {
            Path(path).parts[0]
            for path in self.tracked_files
            if len(Path(path).parts) > 1
        }
        required_paths.update(path for paths in self.layer_paths.values() for path in paths)
        return sorted(path for path in required_paths if path not in explicit_paths)

    def explicit_paths(self) -> set[str]:
        return {
            rule.repository_path
            for rule in self.rules
            if rule.repository_path and not self._has_wildcard(rule.repository_path)
        }

    def missing_paths(self) -> list[str]:
        missing = []
        patterns = {rule.repository_path for rule in self.rules if rule.repository_path}
        patterns.update(path for paths in self.layer_paths.values() for path in paths)
        for pattern in sorted(patterns):
            if self._has_wildcard(pattern):
                continue
            if not (self.root / pattern).exists():
                missing.append(pattern)
        return missing

    def errors(self) -> list[str]:
        errors = []
        if not any(
            rule.pattern == "*" and "@flektor-io/maintainers" in rule.owners
            for rule in self.rules
        ):
            errors.append("CODEOWNERS must route the global '*' rule to @flektor-io/maintainers")
        uncovered = self.uncovered_paths()
        if uncovered:
            errors.append("paths without an explicit owner rule: " + ", ".join(uncovered))
        missing = self.missing_paths()
        if missing:
            errors.append("CODEOWNERS or layer paths do not exist: " + ", ".join(missing))
        invalid_rules = [rule.pattern for rule in self.rules if not rule.owners]
        if invalid_rules:
            errors.append("CODEOWNERS rules have no owner: " + ", ".join(invalid_rules))
        return errors

    @staticmethod
    def _has_wildcard(path: str) -> bool:
        return any(character in path for character in "*?[")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    try:
        checker = CodeownersChecker.load(args.root)
        errors = checker.errors()
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"could not load CODEOWNERS policy: {error}", file=sys.stderr)
        return 2
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(
        "Validated CODEOWNERS ownership for "
        f"{len(checker.explicit_paths())} explicit paths and "
        f"{sum(len(paths) for paths in checker.layer_paths.values())} layer package paths."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
