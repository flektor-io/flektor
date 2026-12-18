from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NUMERIC_TYPE = re.compile(r"^(?:[ui](?:8|16|32|64|128|size)|f(?:32|64)|Duration)$")
CONSTANT_DECLARATION = re.compile(
    r"\b(?P<kind>const|static(?:\s+mut)?)\s+"
    r"(?P<name>[A-Z][A-Z0-9_]*)\s*:\s*"
    r"(?P<type>[^=;]+?)\s*=\s*(?P<value>[^;]+);",
    re.DOTALL,
)
INLINE_CALLS = {
    "Duration::from_secs": re.compile(r"\bDuration\s*::\s*from_secs\s*\("),
    "Duration::from_millis": re.compile(r"\bDuration\s*::\s*from_millis\s*\("),
    "Duration::from_micros": re.compile(r"\bDuration\s*::\s*from_micros\s*\("),
    "Duration::from_nanos": re.compile(r"\bDuration\s*::\s*from_nanos\s*\("),
    "Semaphore::new": re.compile(r"\bSemaphore\s*::\s*new\s*\("),
    "mpsc::channel": re.compile(r"\bmpsc\s*::\s*channel(?:\s*::<[^;{}]*?>)?\s*\("),
    "max_connections": re.compile(r"\bmax_connections\s*\("),
}
CHARACTER_LITERAL = re.compile(
    r"'(?:[^'\\\r\n]|\\(?:[nrt\\0'\"]|x[0-9A-Fa-f]{2}|u\{[0-9A-Fa-f_]+\}))'"
)


@dataclass(frozen=True)
class ScannedConstant:
    id: str
    path: str
    name: str
    value: str
    line: int
    kind: str


class RustProductionScanner:
    """Find numeric constants and selected operational literals in production Rust."""

    EXCLUDED_PARTS = {"target", "vendor", "vendors", "tests", "benches", "examples", "fixtures"}
    SOURCE_ROOTS = (
        "src",
        "crates",
        "engine",
        "connectors",
        "infrastructure",
        "transport",
        "hosting",
        "extensions",
        "apps",
        "plugins",
        "sdk/rust/src",
    )

    def scan(self, root: Path = ROOT) -> list[ScannedConstant]:
        sources: dict[str, str] = {}
        for source_root in self.SOURCE_ROOTS:
            directory = root / source_root
            if not directory.exists():
                continue
            for path in sorted(directory.rglob("*.rs")):
                relative = path.relative_to(root).as_posix()
                if self._excluded(relative):
                    continue
                sources[relative] = path.read_text(encoding="utf-8")
        return self.scan_sources(sources)

    def scan_sources(self, sources: dict[str, str]) -> list[ScannedConstant]:
        found: list[ScannedConstant] = []
        for path, source in sorted(sources.items()):
            if self._excluded(path):
                continue
            clean = _strip_cfg_test_items(_blank_comments_and_strings(source))
            found.extend(self._scan_declarations(path, source, clean))
            found.extend(self._scan_inline_calls(path, source, clean))
        return sorted(found, key=lambda item: (item.path, item.line, item.id))

    @classmethod
    def _excluded(cls, path: str) -> bool:
        parts = set(Path(path).parts)
        source = Path(path)
        filename = source.name.lower()
        is_test_file = (
            source.stem.lower() == "tests"
            or filename.startswith("test_")
            or filename.endswith("_tests.rs")
        )
        return bool(parts & cls.EXCLUDED_PARTS) or is_test_file or path.startswith("scripts/") or (
            "benchmarks" in parts or "campaign" in filename or "benchmark" in filename
        )

    @staticmethod
    def _scan_declarations(path: str, source: str, clean: str) -> list[ScannedConstant]:
        found: list[ScannedConstant] = []
        ordinals: Counter[tuple[str, str]] = Counter()
        for match in CONSTANT_DECLARATION.finditer(clean):
            declared_type = " ".join(match.group("type").split())
            if not NUMERIC_TYPE.fullmatch(declared_type):
                continue
            kind = "constant"
            name = match.group("name")
            ordinal_key = (kind, name)
            ordinal = ordinals[ordinal_key]
            ordinals[ordinal_key] += 1
            value = " ".join(source[match.start("value"):match.end("value")].split())
            found.append(
                ScannedConstant(
                    f"{path}::{kind}:{name}:{ordinal}",
                    path,
                    name,
                    value,
                    clean.count("\n", 0, match.start()) + 1,
                    kind,
                )
            )
        return found

    @staticmethod
    def _scan_inline_calls(path: str, source: str, clean: str) -> list[ScannedConstant]:
        found: list[ScannedConstant] = []
        ordinals: Counter[str] = Counter()
        for name, pattern in INLINE_CALLS.items():
            for match in pattern.finditer(clean):
                open_paren = clean.find("(", match.start(), match.end())
                value_range = _first_argument_range(clean, open_paren + 1)
                if value_range is None:
                    continue
                argument = clean[slice(*value_range)]
                if not _looks_numeric(argument):
                    continue
                ordinal = ordinals[name]
                ordinals[name] += 1
                value = " ".join(source[slice(*value_range)].split())
                found.append(
                    ScannedConstant(
                        f"{path}::inline:{name}:{ordinal}",
                        path,
                        name,
                        value,
                        clean.count("\n", 0, match.start()) + 1,
                        "inline",
                    )
                )
        return found


def _blank_comments_and_strings(source: str) -> str:
    output = list(source)
    index = 0
    block_depth = 0
    state = "code"
    raw_end = ""
    while index < len(source):
        if state == "line":
            if source[index] == "\n":
                state = "code"
            else:
                output[index] = " "
            index += 1
            continue
        if state == "block":
            if source.startswith("/*", index):
                block_depth += 1
                output[index:index + 2] = "  "
                index += 2
            elif source.startswith("*/", index):
                block_depth -= 1
                output[index:index + 2] = "  "
                index += 2
                if block_depth == 0:
                    state = "code"
            else:
                if source[index] != "\n":
                    output[index] = " "
                index += 1
            continue
        if state in {"string", "raw"}:
            if source[index] != "\n":
                output[index] = " "
            if state == "string":
                if source[index] == "\\":
                    if index + 1 < len(source) and source[index + 1] != "\n":
                        output[index + 1] = " "
                    index += 2
                    continue
                if source[index] == '"':
                    state = "code"
            elif source.startswith(raw_end, index):
                output[index:index + len(raw_end)] = " " * len(raw_end)
                index += len(raw_end)
                state = "code"
                continue
            index += 1
            continue
        if source.startswith("//", index):
            output[index:index + 2] = "  "
            index += 2
            state = "line"
            continue
        if source.startswith("/*", index):
            output[index:index + 2] = "  "
            index += 2
            state = "block"
            block_depth = 1
            continue
        if source[index] == "'":
            character = CHARACTER_LITERAL.match(source, index)
            if character:
                end = character.end()
                output[index:end] = " " * (end - index)
                index = end
                continue
        raw = re.match(r"(?:br|r)(?P<hashes>#{0,})\"", source[index:])
        if raw:
            token_len = len(raw.group(0))
            output[index:index + token_len] = " " * token_len
            raw_end = '"' + raw.group("hashes")
            index += token_len
            state = "raw"
            continue
        if source[index] == '"':
            output[index] = " "
            state = "string"
        index += 1
    return "".join(output)


_CFG_ATTRIBUTE = re.compile(r"#\s*\[\s*cfg\s*\(")


def _top_level_arguments(text: str) -> list[str]:
    arguments: list[str] = []
    depth = 0
    current: list[str] = []
    for char in text:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == "," and depth == 0:
            arguments.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    arguments.append("".join(current).strip())
    return [argument for argument in arguments if argument]


def _is_test_predicate(predicate: str) -> bool:
    predicate = predicate.strip()
    if predicate == "test":
        return True
    if predicate.startswith("all") and predicate[3:].lstrip().startswith("("):
        inner = predicate[predicate.index("(") + 1 : predicate.rindex(")")]
        return any(_is_test_predicate(argument) for argument in _top_level_arguments(inner))
    return False


def _cfg_test_attributes(source: str, start: int):
    for match in _CFG_ATTRIBUTE.finditer(source, start):
        depth = 1
        index = match.end()
        while index < len(source) and depth:
            if source[index] == "(":
                depth += 1
            elif source[index] == ")":
                depth -= 1
            index += 1
        closing = source.find("]", index)
        if depth == 0 and closing >= 0 and not source[index:closing].strip():
            if _is_test_predicate(source[match.end() : index - 1]):
                yield match.start(), closing + 1


def _strip_cfg_test_items(source: str) -> str:
    output = list(source)
    search_from = 0
    while attribute := next(_cfg_test_attributes(source, search_from), None):
        attribute_start, attribute_end = attribute
        opening = source.find("{", attribute_end)
        semicolon = source.find(";", attribute_end)
        if semicolon >= 0 and (opening < 0 or semicolon < opening):
            end = semicolon + 1
        elif opening >= 0:
            depth = 0
            end = opening
            while end < len(source):
                if source[end] == "{":
                    depth += 1
                elif source[end] == "}":
                    depth -= 1
                    if depth == 0:
                        end += 1
                        break
                end += 1
        else:
            end = attribute_end
        for index in range(attribute_start, end):
            if output[index] != "\n":
                output[index] = " "
        search_from = end
    return "".join(output)


def _first_argument_range(source: str, start: int) -> tuple[int, int] | None:
    depth = {"(": 0, "[": 0, "{": 0}
    for index in range(start, len(source)):
        char = source[index]
        if char == "," and all(value == 0 for value in depth.values()):
            return start, index
        if char == ")" and all(value == 0 for value in depth.values()):
            return start, index
        if char == "(":
            depth["("] += 1
        elif char == ")":
            depth["("] -= 1
        elif char == "[":
            depth["["] += 1
        elif char == "]":
            depth["["] -= 1
        elif char == "{":
            depth["{"] += 1
        elif char == "}":
            depth["{"] -= 1
    return None


def _looks_numeric(argument: str) -> bool:
    value = argument.strip()
    if not value or not re.match(r"(?:\d|\.\d)", value):
        return False
    return bool(re.fullmatch(r"[\dA-Za-z_ .+*/%()<>|&-]+", value))
