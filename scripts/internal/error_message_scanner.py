"""Find user-controlled interpolations in Rust error and log messages."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Interpolation:
    path: str
    line: int
    kind: str
    expression: str
    format_spec: str
    field_type: str | None
    reason: str | None


class RustMessageScanner:
    MACRO = re.compile(r"(?:(?:tracing|log)::)?\b(error|warn|info|format|write)\s*!")
    EXCEPTION = re.compile(r"//\s*lint:\s*allow-message-value\(([^)]*)\)")
    TEST_MODULE = re.compile(r"#\[\s*cfg\(\s*test\s*\)\s*\]\s*mod\s+tests\s*\{")

    def scan(self, path: str, source: str) -> list[Interpolation]:
        masked = self._code_mask(source)
        test_ranges = self._test_ranges(source, masked)
        found: list[Interpolation] = []
        for start, end, attribute in self._error_attributes(source, masked):
            if self._inside(start, test_ranges):
                continue
            literal = self._first_string(attribute, 0)
            if literal is None:
                continue
            field_types = self._field_types(source, end)
            bindings = self._attribute_bindings(attribute)
            found.extend(
                self._interpolations(path, source, start, end, "error", literal[0], field_types, bindings)
            )

        for match in self.MACRO.finditer(masked):
            start = match.start()
            if self._inside(start, test_ranges):
                continue
            opening = self._next_non_space(source, match.end())
            if opening >= len(source) or source[opening] not in "([{":
                continue
            closing = self._group_end(source, opening)
            if closing is None:
                continue
            body = source[opening + 1 : closing]
            macro = match.group(1)
            if macro in {"error", "warn", "info"}:
                found.extend(self._log_fields(path, source, start, closing, body))
            message = self._macro_string(body)
            if message is None:
                continue
            literal, bindings = message
            if macro == "format" and not self._is_error_context(source, start, closing):
                continue
            if macro == "write" and not self._is_display_context(source, start):
                continue
            kind = "log" if macro in {"error", "warn", "info"} else "display" if macro == "write" else "format"
            found.extend(self._interpolations(path, source, start, closing, kind, literal, {}, bindings))
        return found

    def _log_fields(self, path: str, source: str, start: int, end: int, body: str):
        line = source.count("\n", 0, start) + 1
        reason = self._exception_reason(source, start, end)
        found: list[Interpolation] = []
        for raw_argument in self._split_arguments(body):
            argument = raw_argument.strip()
            if not argument or argument.startswith("target:"):
                continue
            named = re.match(
                r"(?:\?|%)?([A-Za-z_][A-Za-z_0-9]*)\s*=\s*(.+)$",
                argument,
                re.DOTALL,
            )
            if named:
                expression = named.group(2).strip().lstrip("?%").strip()
            elif argument.startswith(("?", "%")):
                expression = argument[1:].strip()
            else:
                continue
            found.append(
                Interpolation(
                    path,
                    line,
                    "log-field",
                    expression,
                    "",
                    None,
                    reason,
                )
            )
        return found

    def _error_attributes(self, source: str, masked: str):
        cursor = 0
        while True:
            start = masked.find("#[error", cursor)
            if start < 0:
                return
            opening = source.find("(", start)
            if opening < 0:
                return
            closing = self._group_end(source, opening)
            if closing is None:
                return
            end = closing + 1
            if end < len(source) and source[end] == "]":
                yield start, end + 1, source[start : closing + 1]
                cursor = end + 1
            else:
                cursor = closing + 1

    def _interpolations(self, path, source, start, end, kind, literal, field_types, bindings=None):
        reason = self._exception_reason(source, start, end)
        line = source.count("\n", 0, start) + 1
        return [
            Interpolation(
                path,
                line,
                kind,
                (bindings or {}).get(expression, expression),
                spec,
                field_types.get(expression),
                reason,
            )
            for expression, spec in self._placeholders(literal)
        ]

    def _macro_string(self, body: str) -> tuple[str, dict[str, str]] | None:
        arguments = self._split_arguments(body)
        for index, argument in enumerate(arguments):
            candidate = argument.strip()
            if candidate.startswith("target:"):
                continue
            literal = self._first_string(candidate, 0)
            if literal is None or not re.match(r'r#+?"|r"|"', candidate):
                continue
            bindings: dict[str, str] = {}
            positional = 0
            for argument_index, raw_argument in enumerate(arguments):
                if argument_index == index:
                    continue
                value = raw_argument.strip()
                if value.startswith("target:"):
                    continue
                named = re.match(r"(?:\?|%)?([A-Za-z_][A-Za-z_0-9]*)\s*=\s*(.+)$", value, re.DOTALL)
                if named:
                    expression = named.group(2).strip().lstrip("?%").strip()
                    bindings[named.group(1)] = self._expression_name(expression)
                elif argument_index > index:
                    bindings[str(positional)] = self._expression_name(value)
                    positional += 1
            return literal[0], bindings
        return None

    def _attribute_bindings(self, attribute: str) -> dict[str, str]:
        opening = attribute.find("(")
        if opening < 0:
            return {}
        arguments = self._split_arguments(attribute[opening + 1 : -1])
        bindings: dict[str, str] = {}
        positional = 0
        for raw_argument in arguments[1:]:
            value = raw_argument.strip()
            if not value:
                continue
            named = re.match(r"([A-Za-z_][A-Za-z_0-9]*)\s*=\s*(.+)$", value, re.DOTALL)
            if named:
                bindings[named.group(1)] = named.group(2).strip()
            else:
                bindings[str(positional)] = value
                positional += 1
        return bindings

    @staticmethod
    def _expression_name(expression: str) -> str:
        match = re.search(r"(?:r#)?([A-Za-z_][A-Za-z_0-9]*)\s*$", expression.rstrip("), "))
        return match.group(1).removeprefix("r#") if match else expression

    def _field_types(self, source: str, end: int) -> dict[str, str]:
        cursor = self._next_non_space(source, end)
        while source.startswith("#[", cursor):
            attribute_end = self._group_end(source, cursor + 1, "[", "]")
            if attribute_end is None:
                return {}
            cursor = self._next_non_space(source, attribute_end + 1)
        item = re.match(r"(?:pub(?:\([^)]*\))?\s+)?(struct\s+)?(?:r#)?[A-Za-z_][A-Za-z_0-9]*", source[cursor:])
        if item is None:
            return {}
        cursor += item.end()
        delimiter = self._next_non_space(source, cursor)
        if delimiter >= len(source) or source[delimiter] not in "({":
            return {}
        closing = "}" if source[delimiter] == "{" else ")"
        close = self._group_end(source, delimiter, source[delimiter], closing)
        if close is None:
            return {}
        declarations = re.sub(r"//[^\n]*", "", source[delimiter + 1 : close])
        fields = self._split_arguments(declarations)
        result: dict[str, str] = {}
        for index, raw in enumerate(fields):
            field = re.sub(r"#\[.*?\]\s*", "", raw, flags=re.DOTALL).strip()
            if not field:
                continue
            if source[delimiter] == "(":
                result[str(index)] = field
            elif ":" in field:
                name, type_name = field.split(":", 1)
                result[name.strip().removeprefix("r#")] = type_name.strip()
        return result

    def _placeholders(self, literal: str) -> list[tuple[str, str]]:
        return [(expression, spec) for _, _, expression, spec in self._placeholders_with_spans(literal)]

    def _placeholders_with_spans(self, literal: str) -> list[tuple[int, int, str, str]]:
        values: list[tuple[int, int, str, str]] = []
        index = 0
        positional_index = 0
        while index < len(literal):
            if literal.startswith("{{", index) or literal.startswith("}}", index):
                index += 2
                continue
            if literal[index] != "{":
                index += 1
                continue
            close = literal.find("}", index + 1)
            if close < 0:
                break
            content = literal[index + 1 : close]
            expression, separator, format_spec = content.partition(":")
            expression = expression.partition("!")[0].strip().removeprefix("r#")
            if not expression:
                expression = str(positional_index)
                positional_index += 1
            elif expression.isdecimal():
                positional_index = max(positional_index, int(expression) + 1)
            values.append((index, close + 1, expression, format_spec if separator else ""))
            index = close + 1
        return values

    def _exception_reason(self, source: str, start: int, end: int) -> str | None:
        line_start = source.rfind("\n", 0, start) + 1
        line_end = source.find("\n", end)
        if line_end < 0:
            line_end = len(source)
        current_line = source[line_start:line_end]
        match = self.EXCEPTION.search(current_line)
        if match is None:
            previous_start = source.rfind("\n", 0, line_start - 1) + 1
            previous_line = source[previous_start : line_start - 1]
            match = self.EXCEPTION.search(previous_line)
        return match.group(1).strip() if match else None

    def _is_error_context(self, source: str, start: int, end: int) -> bool:
        prefix = source[max(0, start - 260) : start]
        direct_error = re.search(
            r"(?:\bErr|\b[A-Z][A-Za-z_0-9]*(?:Error|Failure)|\bOperatorError|\bDiagnostic|\bRestError)"
            r"(?:\s*::\s*[A-Za-z_][A-Za-z_0-9]*)?\s*\(\s*$",
            prefix,
        )
        mapped_error = re.search(r"\.map_err\s*\(\s*\|[^|]*\|\s*$", prefix)
        message_binding = re.search(r"\b(?:let\s+)?(?:message|reason|diagnostic)\s*:\s*[^=;]+?=\s*$", prefix)
        return bool(direct_error or mapped_error or message_binding)

    def _is_display_context(self, source: str, position: int) -> bool:
        for match in re.finditer(
            r"\bimpl\b[^{}]{0,240}\bDisplay\s+for\s+([A-Za-z_][A-Za-z_0-9]*)[^{}]*\{",
            source[:position],
        ):
            opening = source.find("{", match.start(), match.end())
            closing = self._group_end(source, opening, "{", "}")
            if (
                closing is not None
                and position < closing
                and self._is_error_type(source, match.group(1))
            ):
                return True
        return False

    @staticmethod
    def _is_error_type(source: str, type_name: str) -> bool:
        if type_name.endswith(("Error", "Failure", "Fault")):
            return True
        escaped_name = re.escape(type_name)
        if re.search(
            rf"\bimpl(?:\s*<[^>]+>)?\s+(?:(?:std|core)::error::)?Error\s+for\s+{escaped_name}\b",
            source,
        ):
            return True
        for match in re.finditer(r"#\[derive\(([^)]*)\)\][\s\S]{0,320}", source):
            if not re.search(r"(?:^|[,\s])(?:thiserror::)?Error(?:[,\s]|$)", match.group(1)):
                continue
            declaration = re.search(
                r"\b(?:pub(?:\([^)]*\))?\s+)?(?:enum|struct)\s+([A-Za-z_][A-Za-z_0-9]*)\b",
                match.group(0),
            )
            if declaration and declaration.group(1) == type_name:
                return True
        return False

    def _test_ranges(self, source: str, masked: str) -> list[tuple[int, int]]:
        ranges: list[tuple[int, int]] = []
        for match in self.TEST_MODULE.finditer(masked):
            opening = match.end() - 1
            closing = self._group_end(source, opening, "{", "}")
            if closing is not None:
                ranges.append((match.start(), closing + 1))
        return ranges

    def _code_mask(self, source: str) -> str:
        masked = list(source)
        cursor = 0
        while cursor < len(source):
            if source.startswith("//", cursor):
                end = source.find("\n", cursor)
                end = len(source) if end < 0 else end
                self._blank(masked, source, cursor, end)
                cursor = end
                continue
            if source.startswith("/*", cursor):
                depth = 1
                end = cursor + 2
                while end < len(source) and depth:
                    if source.startswith("/*", end):
                        depth += 1
                        end += 2
                    elif source.startswith("*/", end):
                        depth -= 1
                        end += 2
                    else:
                        end += 1
                self._blank(masked, source, cursor, end)
                cursor = end
                continue
            raw = re.match(r"(?:br|r)(#+)?\"", source[cursor:])
            if raw:
                marker = '"' + (raw.group(1) or "")
                content_start = cursor + raw.end()
                closing = source.find(marker, content_start)
                end = len(source) if closing < 0 else closing + len(marker)
                self._blank(masked, source, cursor, end)
                cursor = end
                continue
            if source[cursor] == '"':
                literal = self._read_string(source, cursor)
                end = literal[1] if literal else len(source)
                self._blank(masked, source, cursor, end)
                cursor = end
                continue
            cursor += 1
        return "".join(masked)

    @staticmethod
    def _blank(masked: list[str], source: str, start: int, end: int) -> None:
        for index in range(start, end):
            if source[index] != "\n":
                masked[index] = " "

    @staticmethod
    def _inside(position: int, ranges: list[tuple[int, int]]) -> bool:
        return any(start <= position < end for start, end in ranges)

    def _first_string(self, source: str, cursor: int) -> tuple[str, int] | None:
        while cursor < len(source):
            if source.startswith("//", cursor):
                newline = source.find("\n", cursor)
                if newline < 0:
                    return None
                cursor = newline + 1
            elif source.startswith("/*", cursor):
                close = source.find("*/", cursor + 2)
                if close < 0:
                    return None
                cursor = close + 2
            elif raw := self._raw_string_end(source, cursor):
                return raw
            elif re.match(r'r#+?"|r"|"', source[cursor:]):
                return self._read_string(source, cursor)
            else:
                cursor += 1
        return None

    def _read_string(self, source: str, start: int) -> tuple[str, int] | None:
        raw = re.match(r'r(#+)?"', source[start:])
        if raw:
            marker = '"' + (raw.group(1) or "")
            content_start = start + raw.end()
            end = source.find(marker, content_start)
            return (source[content_start:end], end + len(marker)) if end >= 0 else None
        if source[start] != '"':
            return None
        index = start + 1
        escaped = False
        while index < len(source):
            char = source[index]
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                return source[start + 1 : index], index + 1
            index += 1
        return None

    def _split_arguments(self, source: str) -> list[str]:
        return [source[start:end] for start, end in self._split_argument_spans(source)]

    def _split_argument_spans(self, source: str) -> list[tuple[int, int]]:
        spans: list[tuple[int, int]] = []
        start = 0
        cursor = 0
        stack: list[str] = []
        while cursor < len(source):
            if source.startswith("//", cursor):
                newline = source.find("\n", cursor)
                cursor = len(source) if newline < 0 else newline + 1
                continue
            if source.startswith("/*", cursor):
                close = source.find("*/", cursor + 2)
                cursor = len(source) if close < 0 else close + 2
                continue
            if raw := self._raw_string_end(source, cursor):
                cursor = raw[1]
                continue
            if source[cursor] == '"':
                literal = self._read_string(source, cursor)
                if literal:
                    cursor = literal[1]
                    continue
            char = source[cursor]
            if char in "([{<":
                stack.append({"(": ")", "[": "]", "{": "}", "<": ">"}[char])
            elif char in ")]}>" and stack and char == stack[-1]:
                stack.pop()
            elif char == "," and not stack:
                spans.append((start, cursor))
                start = cursor + 1
            cursor += 1
        spans.append((start, len(source)))
        return spans

    def _group_end(self, source: str, opening: int, left: str = "(", right: str = ")") -> int | None:
        if opening >= len(source) or source[opening] != left:
            return None
        depth = 0
        cursor = opening
        while cursor < len(source):
            if source.startswith("//", cursor):
                newline = source.find("\n", cursor)
                cursor = len(source) if newline < 0 else newline + 1
                continue
            if source.startswith("/*", cursor):
                close = source.find("*/", cursor + 2)
                cursor = len(source) if close < 0 else close + 2
                continue
            if raw := self._raw_string_end(source, cursor):
                cursor = raw[1]
                continue
            if source[cursor] == '"':
                literal = self._read_string(source, cursor)
                if literal:
                    cursor = literal[1]
                    continue
            if source[cursor] == left:
                depth += 1
            elif source[cursor] == right:
                depth -= 1
                if depth == 0:
                    return cursor
            cursor += 1
        return None

    def _raw_string_end(self, source: str, start: int) -> tuple[str, int] | None:
        match = re.match(r"(?:br|r)(#+)?\"", source[start:])
        if match is None:
            return None
        marker = '"' + (match.group(1) or "")
        content_start = start + match.end()
        closing = source.find(marker, content_start)
        if closing < 0:
            return source[content_start:], len(source)
        return source[content_start:closing], closing + len(marker)

    @staticmethod
    def _next_non_space(source: str, cursor: int) -> int:
        while cursor < len(source) and source[cursor].isspace():
            cursor += 1
        return cursor
