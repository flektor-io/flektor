#!/usr/bin/env python3
"""Explain size and free-function changes in Rust sources. Advisory: findings never fail."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

from check_architecture import free_function_definitions, is_free_function_test_source

ROOT = Path(__file__).resolve().parents[2]
LARGE_FILE_LINES = 1000
CHURN_DAYS = 90
FIRST_PARAMETER = re.compile(r"\(\s*(?:mut\s+)?\w+\s*:\s*&?\s*(?:'\w+\s+)?(?:mut\s+)?([\w:]+)")


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    owner: str
    message: str
    remediation: str

    def render(self) -> str:
        return f"{self.path}:{self.line} [{self.owner}] {self.message}\n    {self.remediation}"


class MaintainabilityReport:
    """Compares the Rust production sources of a worktree with a base revision."""

    def __init__(self, repository: Path, base: str) -> None:
        self.repository = repository
        self.base = self._git("rev-parse", "--verify", f"{base}^{{commit}}").strip()
        self._declared: dict[str, bool] = {}

    def _git(self, *arguments: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(self.repository), *arguments],
            capture_output=True, encoding="utf-8", check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or f"git {arguments[0]} failed")
        return result.stdout

    def changed_sources(self) -> list[str]:
        changed = self._git("diff", "--name-only", "--no-renames", "-z", self.base, "--", "*.rs")
        untracked = self._git("ls-files", "--others", "--exclude-standard", "-z", "--", "*.rs")
        return sorted(
            path
            for path in {*changed.split("\0"), *untracked.split("\0")}
            if path and not is_free_function_test_source(path) and (self.repository / path).is_file()
        )

    def _base_source(self, path: str) -> str:
        try:
            return self._git("show", f"{self.base}:{path}")
        except RuntimeError:
            return ""

    def owner(self, path: str) -> str:
        for directory in (self.repository / path).parents:
            manifest = directory / "Cargo.toml"
            if manifest.is_file():
                package = tomllib.loads(manifest.read_text(encoding="utf-8")).get("package", {})
                if "name" in package:
                    return package["name"]
            if directory == self.repository:
                break
        return "no Cargo package"

    def findings(self) -> list[Finding]:
        sources = self.changed_sources()
        before = {path: self._base_source(path) for path in sources}
        after = {path: (self.repository / path).read_text(encoding="utf-8") for path in sources}
        # A name that already existed in any changed file moved; it is not a new function.
        known = {
            definition[0] for path in sources for definition in free_function_definitions(before[path], path)
        }
        result: list[Finding] = []
        for path in sources:
            owner = self.owner(path)
            for name, _const, _attributes, _signature, line, _module in free_function_definitions(
                after[path], path
            ):
                if name not in known:
                    result.append(self._function_finding(path, owner, name, line, after[path]))
            result.extend(self._size_findings(path, owner, before[path], after[path]))
        return result

    def _declares_type(self, name: str) -> bool:
        """Whether this repository declares the type and can therefore give it a method."""
        if name not in self._declared:
            # `\b` depends on the regular expression library of the platform; --word-regexp does not.
            result = subprocess.run(
                [
                    "git", "-C", str(self.repository), "grep", "--quiet", "--untracked",
                    "--word-regexp", "-E", f"(struct|enum) {name}", "--", "*.rs",
                ],
                check=False,
            )
            self._declared[name] = result.returncode == 0
        return self._declared[name]

    def _function_finding(self, path: str, owner: str, name: str, line: int, source: str) -> Finding:
        text = "".join(source.splitlines(keepends=True)[line - 1 :])
        parameter = FIRST_PARAMETER.search(text.split("{", 1)[0])
        candidate = parameter.group(1).rsplit("::", 1)[-1] if parameter else None
        if candidate and candidate[0].isupper() and self._declares_type(candidate):
            advice = f"Its first parameter is `{candidate}`: consider a method there if that type owns the behavior."
        else:
            advice = "No owning type is evident: keep a pure helper private and beside its caller."
        return Finding(path, line, owner, f"new free function `{name}`", advice)

    def _size_findings(self, path: str, owner: str, before: str, after: str) -> list[Finding]:
        old, new = len(before.splitlines()), len(after.splitlines())
        if new < LARGE_FILE_LINES or new <= old:
            return []
        commits = self._git(
            "rev-list", "--count", f"--since={CHURN_DAYS} days ago", self.base, "--", path
        ).strip()
        return [
            Finding(
                path, 1, owner,
                f"grew from {old} to {new} lines; {commits} commits in {CHURN_DAYS} days before the base",
                "Review whether the added code has a separate reason to change. Size alone is not a defect.",
            )
        ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="HEAD", help="revision to compare the worktree with")
    arguments = parser.parse_args()
    try:
        findings = MaintainabilityReport(ROOT, arguments.base).findings()
    except RuntimeError as error:
        print(f"maintainability report: {error}", file=sys.stderr)
        return 2
    for finding in findings:
        print(finding.render())
    print(f"Advisory: {len(findings)} findings. The enforced checks decide what blocks a change.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
