#!/usr/bin/env python3
"""Lint interpolated Rust error, display, and log messages for user values."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from error_message_scanner import Interpolation, RustMessageScanner


ROOT = Path(__file__).resolve().parents[2]
ALLOWLIST = ROOT / "scripts/internal/error-message-allowlist.json"
NUMERIC_CAST = re.compile(r"\bas\s+(?:[ui](?:8|16|32|64|128|size)|f32|f64)\s*$")
OPERATOR_ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]*(?:\.[A-Z][A-Z0-9_]*)*")
OPERATOR_ERROR_LITERAL = re.compile(r'\bOperatorError::new\(\s*"([^"]+)"')
NUMERIC_TYPES = {
    "bool",
    "f32",
    "f64",
    "i8",
    "i16",
    "i32",
    "i64",
    "i128",
    "isize",
    "u8",
    "u16",
    "u32",
    "u64",
    "u128",
    "usize",
}


@dataclass(frozen=True)
class Finding:
    interpolation: Interpolation
    classification: str

    def render(self) -> str:
        item = self.interpolation
        return f"{item.path}:{item.line}: {self.classification} interpolation {{{item.expression}}} in {item.kind} message"


class ErrorMessageLint:
    def __init__(self, root: Path = ROOT, allowlist_path: Path = ALLOWLIST):
        self.root = root
        self.policy = json.loads(allowlist_path.read_text(encoding="utf-8"))
        self.scanner = RustMessageScanner()
        self.allowed = set(self.policy["allowed_fields"])
        self.forbidden = set(self.policy["forbidden_fields"])

    def scan(self, sources: dict[str, str] | None = None) -> list[Finding]:
        findings: list[Finding] = []
        for path, source in (sources or self._repository_sources()).items():
            for interpolation in self.scanner.scan(path, source):
                classification = self.classify_interpolation(
                    interpolation.expression,
                    interpolation.format_spec,
                    interpolation.field_type,
                )
                if interpolation.reason is not None:
                    classification = "exception"
                findings.append(Finding(interpolation, classification))
        return findings

    def classify_interpolation(
        self,
        expression: str,
        format_spec: str = "",
        field_type: str | None = None,
    ) -> str:
        if expression.startswith(('"', "r\"")):
            return "allowed"
        field = expression.rsplit(".", 1)[-1].removeprefix("r#").strip()
        names = set(re.findall(r"[A-Za-z_][A-Za-z_0-9]*", expression))
        if field in self.forbidden or names & self.forbidden:
            return "forbidden"
        if ".display()" in expression:
            return "forbidden"
        if field.endswith(("_error", "_message")) and field not in self.allowed:
            return "forbidden"
        normalized_type = re.sub(r"\s+", "", field_type or "")
        inner_type = normalized_type.removeprefix("Option<").removesuffix(">")
        if inner_type == "&'staticstr":
            return "allowed"
        if inner_type in NUMERIC_TYPES:
            return "allowed"
        if field.isdecimal():
            return "forbidden"
        if re.search(
            r"\.(?:len|as_millis|as_secs|as_u16|version|execution_id|workflow_id|capability|"
            r"canonical|canonical_key|name|display_name|label|as_code|as_str|kind|revision|"
            r"in_flight|safe_message)\(\)$",
            expression,
        ):
            return "allowed"
        if NUMERIC_CAST.search(expression):
            return "allowed"
        if re.fullmatch(r"(?:missing|missing_ports|names|responders)\.join\(.*,\s*.*\)", expression):
            return "allowed"
        if expression.endswith('["id"]') or expression.endswith('["status"]'):
            return "allowed"
        if field in self.allowed:
            return "allowed"
        if field.isupper() and field:
            return "allowed"
        if "?" in format_spec and normalized_type and any(token in normalized_type for token in ("String", "str", "Error")):
            return "forbidden"
        return "review"

    def report(self, findings: list[Finding]) -> str:
        counts = {name: 0 for name in ("allowed", "forbidden", "review", "exception")}
        for finding in findings:
            counts[finding.classification] += 1
        return "Rust error-message interpolations: " + ", ".join(
            f"{name}={count}" for name, count in counts.items()
        )

    def violations(self, findings: list[Finding]) -> list[str]:
        errors: list[str] = []
        for finding in findings:
            item = finding.interpolation
            if finding.classification in {"forbidden", "review"}:
                errors.append(Finding(item, finding.classification).render())
            if item.reason is not None and len(item.reason) < 9:
                errors.append(f"{item.path}:{item.line}: message-value exception requires a written reason")
        exceptions = sum(finding.classification == "exception" for finding in findings)
        maximum = self.policy["max_exceptions"]
        if exceptions > maximum:
            errors.append(f"message-value exceptions increased: {exceptions} > ratchet {maximum}")
        return errors

    def operator_error_code_violations(self, sources: dict[str, str]) -> list[str]:
        errors: list[str] = []
        for path, source in sources.items():
            if not path.startswith(("connectors/", "plugins/", "sdk/rust/src/operator/")):
                continue
            source = self._mask_test_modules(source)
            for match in OPERATOR_ERROR_LITERAL.finditer(source):
                code = match.group(1)
                if not OPERATOR_ERROR_CODE.fullmatch(code):
                    line = source.count("\n", 0, match.start()) + 1
                    errors.append(
                        f"{path}:{line}: operator error code must use catalog-style uppercase segments"
                    )
        return errors

    def string_error_signature_violations(self, sources: dict[str, str]) -> list[str]:
        allowed: dict[str, Counter[str]] = {}
        errors: list[str] = []
        for entry in self.policy.get("string_error_boundaries", []):
            path = entry.get("path", "")
            functions = entry.get("functions", [])
            reason = entry.get("reason", "").strip()
            if not path or not functions or len(reason) < 12:
                errors.append(
                    "string error boundary entries require a path, functions, and a written rationale"
                )
                continue
            allowed[path] = Counter(functions)

        found: dict[str, Counter[str]] = {}
        for path, source in sources.items():
            signatures = self._string_error_functions(source)
            if signatures:
                found[path] = Counter(signatures)

        for path, functions in found.items():
            unlisted = functions - allowed.get(path, Counter())
            for function, count in sorted(unlisted.items()):
                for _ in range(count):
                    errors.append(
                        f"{path}:{function}: Result<T, String> needs a typed error or a documented boundary rationale"
                    )
        for path, functions in allowed.items():
            stale = functions - found.get(path, Counter())
            for function, count in sorted(stale.items()):
                for _ in range(count):
                    errors.append(
                        f"{path}:{function}: stale string error boundary allowlist entry"
                    )
        return errors

    @staticmethod
    def _string_error_functions(source: str) -> list[str]:
        code = RustMessageScanner()._code_mask(source)
        code = ErrorMessageLint._mask_test_modules(code)
        functions: list[str] = []
        signature = re.compile(r"\b(?:async\s+)?fn\s+([A-Za-z_][A-Za-z_0-9]*)\s*\(")
        for match in signature.finditer(code):
            parameters_start = match.end()
            depth = 1
            parameters_end = parameters_start
            while parameters_end < len(code) and depth:
                character = code[parameters_end]
                if character == "(":
                    depth += 1
                elif character == ")":
                    depth -= 1
                parameters_end += 1
            if depth:
                continue
            header_end = len(code)
            for delimiter in ("{", ";"):
                position = code.find(delimiter, parameters_end)
                if position >= 0:
                    header_end = min(header_end, position)
            return_arrow = code.find("->", parameters_end, header_end)
            if return_arrow < 0:
                continue
            return_type = code[return_arrow + 2:header_end]
            where = re.search(r"\bwhere\b", return_type)
            if where:
                return_type = return_type[:where.start()]
            if ErrorMessageLint._has_string_error_type(return_type):
                functions.append(match.group(1))
        return functions

    @staticmethod
    def _has_string_error_type(type_text: str) -> bool:
        position = 0
        while True:
            start = type_text.find("Result<", position)
            if start < 0:
                return False
            index = start + len("Result<")
            depth = 1
            commas: list[int] = []
            while index < len(type_text) and depth:
                character = type_text[index]
                if character == "<":
                    depth += 1
                elif character == ">":
                    depth -= 1
                elif character == "," and depth == 1:
                    commas.append(index)
                index += 1
            if depth == 0 and commas and type_text[commas[-1] + 1:index - 1].strip() == "String":
                return True
            position = start + len("Result<")

    @staticmethod
    def _mask_test_modules(source: str) -> str:
        result = list(source)
        pattern = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*mod\s+\w+\s*\{")
        for match in pattern.finditer(source):
            opening = source.find("{", match.start(), match.end())
            depth = 1
            index = opening + 1
            while index < len(source) and depth:
                if source[index] == "{":
                    depth += 1
                elif source[index] == "}":
                    depth -= 1
                index += 1
            for offset in range(match.start(), index):
                if result[offset] != "\n":
                    result[offset] = " "
        return "".join(result)

    def _repository_sources(self) -> dict[str, str]:
        result = subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "--", "*.rs"],
            cwd=self.root,
            capture_output=True,
            check=True,
            text=True,
        )
        sources: dict[str, str] = {}
        for name in result.stdout.splitlines():
            path = Path(name)
            if "tests" in path.parts or path.name.endswith("_tests.rs") or path.name == "tests.rs":
                continue
            if "vendor" in path.parts:
                continue
            source_path = self.root / path
            if source_path.is_file():
                sources[name] = source_path.read_text(encoding="utf-8")
        return sources


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-only", action="store_true", help="print classification counts without failing")
    arguments = parser.parse_args()
    try:
        lint = ErrorMessageLint()
        sources = lint._repository_sources()
        findings = lint.scan(sources)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"error-message lint failed to scan the repository: {error}", file=sys.stderr)
        return 1
    print(lint.report(findings))
    errors = lint.violations(findings)
    errors.extend(lint.operator_error_code_violations(sources))
    errors.extend(lint.string_error_signature_violations(sources))
    if arguments.report_only:
        return 0
    if errors:
        for error in errors:
            print(f"error-message lint: {error}", file=sys.stderr)
        return 1
    print("Error-message interpolation policy passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
