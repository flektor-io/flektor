#!/usr/bin/env python3
"""Check error catalog wording, action reuse, and SDK message-based branching."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence


ROOT = Path(__file__).resolve().parents[2]
CONTRACT_PATH = ROOT / "contracts/1.0.0/contract.json"
BASELINE_PATH = ROOT / "contracts/1.0.0/contract-baseline.json"
STABLE_FIELDS = ("scope", "code", "category", "retryable", "terminal", "pausable", "since")
MAX_ACTION_REPEATS = 6
USER_VALUE_PATTERNS = (
    re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.IGNORECASE),
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/-]{8,}", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9_-]{12,}\b"),
    re.compile(r"\b(?:password|token|secret)\s*[:=]\s*\S+", re.IGNORECASE),
)
BRANCH_PATTERNS = (
    re.compile(r"\b(?:error|failure|status|cause)\.message\s*\.\s*(?:includes|contains|startsWith|endsWith|matches)\s*\(\s*(?:'[^']+'|\"[^\"]+\")"),
    re.compile(r"\b(?:error|failure|status|cause)\.message\s*(?:===|!==|==|!=)\s*(?:'[^']+'|\"[^\"]+\")"),
    re.compile(r"(?:'[^']+'|\"[^\"]+\")\s+(?:not\s+)?in\s+(?:error|failure|status|cause)\.message\b"),
    re.compile(r"\bmessage\s*\.\s*(?:includes|contains|startsWith|endsWith|starts_with|ends_with|matches)\s*\(\s*(?:'[^']+'|\"[^\"]+\")"),
    re.compile(r"\bstrings\.(?:Contains|HasPrefix|HasSuffix)\s*\(\s*(?:status\.)?message\s*,\s*\"[^\"]+\""),
)
TYPE_CHECK_OPERAND = re.compile(r"\btypeof\s+[\w.]*$")
SDK_SOURCE_SUFFIXES = {".go", ".java", ".kt", ".py", ".rs", ".ts", ".tsx"}
PARSER_DIAGNOSTIC_SOURCES = {
    "sdk/rust/src/host/config.rs": "Serde diagnostics preserve HostConfigError::UnknownField during configuration parsing.",
}


@dataclass(frozen=True)
class Finding:
    code: str
    field: str
    message: str

    def render(self) -> str:
        return f"{self.code}.{self.field}: {self.message}"


class CatalogTextLint:
    def __init__(self, max_action_repeats: int = MAX_ACTION_REPEATS):
        self.max_action_repeats = max_action_repeats

    def lint(
        self,
        catalog: Mapping[str, Any],
        baseline: Mapping[str, Any] | None = None,
    ) -> list[Finding]:
        errors = catalog.get("components", {}).get("errors", {}).get("errors", [])
        findings: list[Finding] = []
        actions: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
        baseline_entries = self.baseline_entries(baseline)
        seen: set[tuple[str, str]] = set()

        for entry in errors:
            scope = entry.get("scope", "")
            code = entry.get("code", "")
            identity = (scope, code)
            seen.add(identity)
            description = entry.get("description")
            action = entry.get("recommendedAction")
            for field, text in (("description", description), ("recommendedAction", action)):
                if not isinstance(text, str) or not text.strip():
                    findings.append(Finding(code, field, "must be a non-empty string"))
                    continue
                if len(text) < 40 or len(text) > 240:
                    findings.append(Finding(code, field, "must contain 40 through 240 characters"))
                if self.contains_user_value(text):
                    findings.append(Finding(code, field, "contains an example user value or credential"))
            if isinstance(description, str) and description.startswith("The engine reported"):
                findings.append(Finding(code, "description", "must explain the cause instead of using the generic template"))
            if isinstance(action, str):
                actions[action].append(entry)

            previous = baseline_entries.get(identity)
            if previous is not None:
                changed = [field for field in STABLE_FIELDS if entry.get(field) != previous.get(field)]
                if changed:
                    findings.append(Finding(code, "contract", f"changed stable fields: {', '.join(changed)}"))

        for identity in baseline_entries.keys() - seen:
            findings.append(Finding(identity[1], "contract", "original baseline entry is missing"))

        for action, entries in actions.items():
            families = self.families(entries)
            if len(families) > 1:
                codes = ", ".join(sorted(entry.get("code", "") for entry in entries))
                findings.append(Finding(codes, "recommendedAction", "identical action crosses declared scope/category families"))
            for family, family_entries in families.items():
                if len(family_entries) > self.max_action_repeats:
                    codes = ", ".join(sorted(entry.get("code", "") for entry in family_entries))
                    findings.append(Finding(codes, "recommendedAction", f"family {family} repeats an action {len(family_entries)} times"))
        return findings

    @staticmethod
    def families(entries: Sequence[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
        result: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
        for entry in entries:
            family = f"{entry.get('scope', '')}/{entry.get('category', '')}"
            result[family].append(entry)
        return dict(result)

    @staticmethod
    def baseline_entries(baseline: Mapping[str, Any] | None) -> dict[tuple[str, str], Mapping[str, Any]]:
        if baseline is None:
            return {}
        return {
            (entry.get("scope", "sdk"), entry["code"]): entry
            for entry in baseline.get("errors", [])
        }

    @staticmethod
    def contains_user_value(text: str) -> bool:
        return any(pattern.search(text) for pattern in USER_VALUE_PATTERNS)


class SdkMessageBranchLint:
    def __init__(self, root: Path = ROOT):
        self.root = root

    def scan(self) -> list[str]:
        paths = self.production_sources()
        findings: list[str] = []
        for path in paths:
            source = path.read_text(encoding="utf-8")
            if path.relative_to(self.root).as_posix() in PARSER_DIAGNOSTIC_SOURCES:
                continue
            lines = source.splitlines()
            if path.suffix == ".rs":
                lines = self.without_root_test_modules(lines)
            for number, line in enumerate(lines, start=1):
                if self.matches(line):
                    findings.append(f"{path.relative_to(self.root)}:{number}: branches on message text")
        return findings

    @staticmethod
    def matches(line: str) -> bool:
        return any(
            not TYPE_CHECK_OPERAND.search(line[: match.start()])
            for pattern in BRANCH_PATTERNS
            for match in pattern.finditer(line)
        )

    @staticmethod
    def without_root_test_modules(lines: list[str]) -> list[str]:
        result: list[str] = []
        skip = False
        for line in lines:
            if not skip and re.match(r"#\[cfg\((?:test|all\(test\b)", line):
                skip = True
                result.append("")
                continue
            if skip:
                result.append("")
                if line == "}":
                    skip = False
                continue
            result.append(line)
        return result

    def production_sources(self) -> list[Path]:
        result = subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "--", "sdk"],
            cwd=self.root,
            capture_output=True,
            check=True,
            text=True,
        )
        sources = []
        for name in result.stdout.splitlines():
            path = Path(name)
            parts = set(path.parts)
            if "scripts" in parts:
                continue
            if path.suffix not in SDK_SOURCE_SUFFIXES or "test" in path.name.lower():
                continue
            if parts & {"__tests__", "tests", "test", "node_modules", "target", ".generated", "generated"}:
                continue
            source = self.root / path
            if source.is_file():
                sources.append(source)
        return sources


def main() -> int:
    try:
        catalog = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
        baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
        findings = CatalogTextLint().lint(catalog, baseline)
        findings.extend(
            Finding("SDK source", "message", item)
            for item in SdkMessageBranchLint().scan()
        )
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"error catalog text lint failed: {error}", file=sys.stderr)
        return 1
    if findings:
        for finding in findings:
            print(f"error catalog text lint: {finding.render()}", file=sys.stderr)
        return 1
    print("Error catalog wording, action reuse, stable fields, and SDK message branching passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
