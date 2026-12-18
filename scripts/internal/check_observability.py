#!/usr/bin/env python3
"""Check production metric emissions against the versioned observability contract."""

from __future__ import annotations

import json
import re
import sys
import unicodedata
from pathlib import Path

from check_layers import RustSource


ROOT = Path(__file__).resolve().parents[2]


class MetricEmissions:
    """Inspect feature-gated Rust emissions without executing external providers."""

    SOURCE_ROOTS = (
        "apps", "connectors", "engine", "extensions", "hosting", "infrastructure",
        "plugins", "sdk/rust", "transport",
    )
    EXCLUDED_PARTS = {"target", "node_modules", ".git", "vendor", "tests", "benches", "examples"}
    EXCLUDED_STEMS = {"test", "tests", "test_support", "fixtures", "fault_injection"}
    MACRO = re.compile(r"\b(counter|gauge|histogram)\s*!\s*([([{])")
    ALIAS = re.compile(r"\b(counter|gauge|histogram)\s+as\s+\w+")
    NAME = re.compile(r"(?:[A-Za-z_]\w*\s*::\s*)*names\s*::\s*([A-Z][A-Z0-9_]*)")
    CONSTANT = re.compile(r"\bpub\s+const\s+([A-Z][A-Z0-9_]*)\s*:\s*&\s*str\s*=")
    FORBIDDEN_LABELS = {
        "execution_id", "run_id", "request_id", "node_id", "tenant", "owner_id",
        "idempotency_key",
    }

    def __init__(self, descriptors: list[dict], constants: dict[str, str]) -> None:
        self.catalog = {descriptor["name"]: descriptor for descriptor in descriptors}
        self.constants = constants

    @classmethod
    def load(cls, root: Path = ROOT) -> MetricEmissions:
        snapshot = json.loads(
            (root / "contracts/1.0.0/fixtures/observability-snapshot.json").read_text()
        )
        source = (root / "engine/host-api/src/telemetry/metrics.rs").read_text()
        code = RustSource.mask_non_code(source)
        constants = {}
        for match in cls.CONSTANT.finditer(code):
            end = code.index(";", match.end())
            constants[match[1]] = cls.string(source[match.end():end].strip())
        return cls(snapshot["metrics"], constants)

    @staticmethod
    def string(value: str) -> str:
        raw = re.fullmatch(r'r(#*)"(.*)"\1', value, flags=re.DOTALL)
        if raw:
            return raw[2]
        if re.fullmatch(r'"(?:[^"\\]|\\.)*"', value, flags=re.DOTALL):
            return json.loads(value)
        raise ValueError("metric names and label keys must be explicit string literals")

    @classmethod
    def sources(cls, root: Path = ROOT) -> dict[str, str]:
        sources = {}
        for directory in cls.SOURCE_ROOTS:
            for path in (root / directory).rglob("*.rs"):
                relative = path.relative_to(root)
                if cls.EXCLUDED_PARTS.intersection(relative.parts):
                    continue
                if path.stem in cls.EXCLUDED_STEMS or path.stem.endswith("_tests"):
                    continue
                sources[relative.as_posix()] = path.read_text(encoding="utf-8")
        return sources

    @staticmethod
    def helper_callers(sources: dict[str, str]) -> list[str]:
        """Require each emitting helper to have a production caller."""
        owner = "engine/host-api/src/telemetry/metrics.rs"
        helpers = RustSource.production_code(sources[owner])
        names = set()
        for match in re.finditer(r"(?ms)^    pub fn (\w+)\([^\n]*\).*?^    }", helpers):
            if not re.search(r"\bmetrics::(?:counter|gauge|histogram)!", match[0]):
                continue
            names.add(match[1])
        call = re.compile(r"\bMetrics\s*::\s*(\w+)\s*\(")
        for path, source in sources.items():
            if path != owner and any(match[1] in names for match in call.finditer(source)):
                names.difference_update(match[1] for match in call.finditer(RustSource.production_code(source)))
        return [f"{owner}: emitting helper has no production caller: {name}" for name in sorted(names)]

    @staticmethod
    def arguments(source: str, code: str, opening: int) -> list[str]:
        pairs = {"(": ")", "[": "]", "{": "}"}
        stack = [pairs[code[opening]]]
        arguments = []
        start = opening + 1
        for cursor in range(start, len(code)):
            character = code[cursor]
            if character in pairs:
                stack.append(pairs[character])
            elif character in ")]}":
                if character != stack.pop():
                    raise ValueError("unbalanced metric emission")
                if not stack:
                    arguments.append(source[start:cursor].strip())
                    return [argument for argument in arguments if argument]
            elif character == "," and len(stack) == 1:
                arguments.append(source[start:cursor].strip())
                start = cursor + 1
        raise ValueError("unterminated metric emission")

    def emission(self, kind: str, arguments: list[str]) -> str:
        if not arguments:
            raise ValueError("metric emission has no name")
        name_match = self.NAME.fullmatch(arguments[0])
        name = (
            self.constants.get(name_match[1])
            if name_match else self.string(arguments[0])
        )
        if name not in self.catalog:
            raise ValueError(f"uncataloged metric: {arguments[0]}")
        descriptor = self.catalog[name]
        if descriptor["kind"] != kind:
            raise ValueError(f"{name} emits {kind}, catalog requires {descriptor['kind']}")
        labels = []
        for argument in arguments[1:]:
            code = RustSource.mask_non_code(argument)
            arrow = code.find("=>")
            if arrow < 0:
                raise ValueError(f"{name} requires explicit label keys; dynamic label lists are unchecked")
            label = self.string(argument[:arrow].strip())
            if label in self.FORBIDDEN_LABELS:
                raise ValueError(f"{name} emits forbidden identifier label: {label}")
            if label in labels:
                raise ValueError(f"{name} repeats label: {label}")
            labels.append(label)
        if set(labels) != set(descriptor["labelKeys"]):
            raise ValueError(f"{name} emits labels {sorted(labels)}, catalog requires {descriptor['labelKeys']}")
        return name

    def inspect(self, sources: dict[str, str]) -> tuple[list[str], int, set[str]]:
        errors = []
        count = 0
        names = set()
        for path, source in sorted(sources.items()):
            if not self.MACRO.search(source) and not self.ALIAS.search(source):
                continue
            code = RustSource.production_code(source)
            for match in self.ALIAS.finditer(code):
                line = source.count("\n", 0, match.start()) + 1
                errors.append(f"{path}:{line}: metric macros must retain their canonical names for the contract scan")
            for match in self.MACRO.finditer(code):
                count += 1
                line = source.count("\n", 0, match.start()) + 1
                try:
                    arguments = self.arguments(source, code, match.end() - 1)
                    names.add(self.emission(match[1], arguments))
                except ValueError as error:
                    errors.append(f"{path}:{line}: {error}")
        return errors, count, names

    def inspect_alerts(self, alerts: str, runbooks: str) -> tuple[list[str], int]:
        errors = []
        anchors = self.runbook_anchors(runbooks)
        rules = re.split(r"(?m)^\s{6}- alert:\s*[^\n]+\n", alerts)[1:]
        for index, rule in enumerate(rules, start=1):
            expression = re.search(r"(?m)^\s{8}expr:\s*(.+)$", rule)
            if expression is None:
                errors.append(f"alert rule {index} has no expression")
            else:
                metrics = set(re.findall(r"\bflektor_[A-Za-z0-9_:]+", expression[1]))
                if not metrics:
                    errors.append(f"alert rule {index} references no Flektor metric")
                for emitted in sorted(metrics):
                    name = next(
                        (
                            emitted.removesuffix(suffix)
                            for suffix in ("_bucket", "_sum", "_count")
                            if emitted.endswith(suffix)
                        ),
                        emitted,
                    )
                    descriptor = self.catalog.get(name)
                    if descriptor is None:
                        errors.append(f"alert rule {index} references uncataloged metric: {emitted}")
                    elif name != emitted and descriptor["kind"] != "histogram":
                        errors.append(f"alert rule {index} uses a histogram suffix on non-histogram: {emitted}")

            runbook = re.search(r"(?m)^\s{10}runbook:\s*([^\s]+)\s*$", rule)
            if runbook is None:
                errors.append(f"alert rule {index} has no runbook annotation")
                continue
            target = runbook[1]
            path, separator, anchor = target.partition("#")
            if path != "docs/operations/runbooks.md" or not separator or not anchor:
                errors.append(f"alert rule {index} has an invalid runbook target: {target}")
            elif anchor not in anchors:
                errors.append(f"alert rule {index} references missing runbook anchor: {anchor}")
        return errors, len(rules)

    @staticmethod
    def runbook_anchors(source: str) -> set[str]:
        anchors = set(re.findall(r'<a\s+id=["\']([^"\']+)["\']', source, re.IGNORECASE))
        for heading in re.findall(r"(?m)^#{1,6}\s+(.+?)\s*#*\s*$", source):
            text = re.sub(r"`([^`]*)`", r"\1", heading)
            text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
            normalized = unicodedata.normalize("NFKD", text)
            ascii_text = "".join(character for character in normalized if not unicodedata.combining(character))
            slug = re.sub(r"[^a-z0-9 -]", "", ascii_text.lower())
            anchors.add(re.sub(r"\s+", "-", slug.strip()))
        return anchors


class TraceAttributeEmissions:
    """Inspect production span and structured-event keys against the snapshot."""

    MACRO = re.compile(
        r"\b(?:[A-Za-z_]\w*\s*::\s*)*(trace|debug|info|warn|error|event|span)\s*!\s*([([{])"
    )
    ALIAS = re.compile(
        r"\b(?:trace|debug|info|warn|error|event|span)\s+as\s+\w+"
    )
    CALL = re.compile(r"\.with_attribute\s*\(")
    INSERT = re.compile(r"\battributes\s*\.\s*insert\s*\(")
    DEFAULT_FUNCTION = re.compile(r"\bfn\s+new_with_seed\s*\(")
    STRING = r'(?:"(?:[^"\\]|\\.)*"|r#+".*?"#+|r".*?")'
    FIELD = re.compile(r"(?:[?%]\s*)?([A-Za-z_]\w*)\s*=")
    SHORTHAND = re.compile(r"(?:[?%]\s*)?([A-Za-z_]\w*)\s*$")
    METADATA = {"level", "name", "parent", "target"}
    FORBIDDEN_KEYS = {
        "authorization", "correlation_id", "idempotency_key", "owner_id", "payload",
        "request", "request_id", "secret", "tenant", "tenant_id", "token",
    }

    def __init__(self, descriptors: list[dict]) -> None:
        self.descriptors = descriptors
        self.catalog = {descriptor["key"]: descriptor for descriptor in descriptors}

    @classmethod
    def load(cls, root: Path = ROOT) -> TraceAttributeEmissions:
        snapshot = json.loads(
            (root / "contracts/1.0.0/fixtures/observability-snapshot.json").read_text()
        )
        return cls(snapshot["traceAttributes"])

    @staticmethod
    def _message_literal(argument: str) -> bool:
        value = argument.strip()
        return bool(
            re.fullmatch(r'"(?:[^"\\]|\\.)*"', value, flags=re.DOTALL)
            or re.fullmatch(r'r(#+)?".*"\1', value, flags=re.DOTALL)
        )

    @classmethod
    def _macro_keys(cls, arguments: list[str]) -> tuple[list[str], list[str]]:
        keys = []
        errors = []
        for argument in arguments:
            masked = RustSource.mask_non_code(argument).strip()
            if cls._message_literal(argument):
                keys.append("message")
                continue
            if not masked or re.match(r"(?:level|name|parent|target)\s*:", masked):
                continue
            field = cls.FIELD.match(masked)
            if field:
                key = field[1]
                if key not in cls.METADATA:
                    keys.append(key)
                continue
            shorthand = cls.SHORTHAND.fullmatch(masked)
            if shorthand:
                keys.append(shorthand[1])
                continue
            if re.fullmatch(r"Level\s*::\s*[A-Z]+", masked):
                continue
            errors.append(f"cannot determine tracing attribute key from {argument.strip()!r}")
        return keys, errors

    @classmethod
    def _literal_key(cls, argument: str, *, owned: bool = False) -> str:
        suffix = r"(?:\s*\.\s*into\s*\(\s*\))?" if owned else ""
        match = re.fullmatch(rf"\s*({cls.STRING}){suffix}\s*", argument, flags=re.DOTALL)
        if match is None:
            raise ValueError("attribute key must be a string literal")
        return MetricEmissions.string(match[1])

    def _check(self, path: str, line: int, key: str, surface: str) -> str | None:
        descriptor = self.catalog.get(key)
        if descriptor is None:
            return f"{path}:{line}: unlisted {surface} attribute: {key}"
        if key in self.FORBIDDEN_KEYS and descriptor["class"] != "forbidden":
            return f"{path}:{line}: sensitive attribute must remain forbidden: {key}"
        if descriptor["class"] == "forbidden":
            return f"{path}:{line}: forbidden {surface} attribute: {key}"
        if not descriptor.get(surface, False):
            return f"{path}:{line}: {surface} attribute is not allowed: {key}"
        if descriptor["class"] == "correlation_identifier" and surface != "spans":
            return f"{path}:{line}: correlation identifier is allowed on spans only: {key}"
        return None

    @staticmethod
    def _function_body(source: str, code: str, match: re.Match[str]) -> str:
        opening = code.find("{", match.end())
        if opening < 0:
            raise ValueError("unterminated span constructor")
        depth = 0
        for cursor in range(opening, len(code)):
            if code[cursor] == "{":
                depth += 1
            elif code[cursor] == "}":
                depth -= 1
                if depth == 0:
                    return source[opening + 1:cursor]
        raise ValueError("unterminated span constructor")

    def inspect(self, sources: dict[str, str]) -> tuple[list[str], int, int]:
        errors = []
        span_count = 0
        event_count = 0
        if len(self.catalog) != len(self.descriptors):
            errors.append("trace-attribute catalog contains duplicate keys")
        for descriptor in self.descriptors:
            key = descriptor["key"]
            attribute_class = descriptor["class"]
            if attribute_class not in {
                "low_cardinality", "correlation_identifier", "forbidden"
            }:
                errors.append(f"trace-attribute catalog has an unknown class: {key}")
            if attribute_class == "correlation_identifier" and (
                not descriptor.get("spans", False)
                or descriptor.get("events", False)
                or descriptor.get("metricLabels", False)
            ):
                errors.append(f"correlation identifier must be span-only and not a metric label: {key}")
            if attribute_class == "forbidden" and any(
                descriptor.get(surface, False)
                for surface in ("spans", "events", "metricLabels")
            ):
                errors.append(f"forbidden trace attribute has an allowed surface: {key}")
            if descriptor.get("metricLabels", False) and attribute_class != "low_cardinality":
                errors.append(f"metric label permission requires a low-cardinality attribute: {key}")
        for path, source in sorted(sources.items()):
            code = RustSource.production_code(source)
            for match in self.ALIAS.finditer(code):
                line = source.count("\n", 0, match.start()) + 1
                errors.append(f"{path}:{line}: tracing macros must retain their canonical names")
            for match in self.MACRO.finditer(code):
                line = source.count("\n", 0, match.start()) + 1
                try:
                    arguments = MetricEmissions.arguments(source, code, match.end() - 1)
                    keys, parse_errors = self._macro_keys(arguments)
                except ValueError as error:
                    errors.append(f"{path}:{line}: {error}")
                    continue
                errors.extend(f"{path}:{line}: {error}" for error in parse_errors)
                surface = "spans" if match[1] == "span" else "events"
                if surface == "spans":
                    span_count += 1
                else:
                    event_count += 1
                for key in keys:
                    error = self._check(path, line, key, surface)
                    if error:
                        errors.append(error)
            for match in self.CALL.finditer(code):
                line = source.count("\n", 0, match.start()) + 1
                try:
                    arguments = MetricEmissions.arguments(source, code, match.end() - 1)
                    key = self._literal_key(arguments[0])
                except (ValueError, IndexError) as error:
                    errors.append(f"{path}:{line}: span attribute keys must be string literals: {error}")
                    continue
                span_count += 1
                error = self._check(path, line, key, "spans")
                if error:
                    errors.append(error)
            if path.endswith("engine/host-api/src/telemetry/contract.rs"):
                for match in self.DEFAULT_FUNCTION.finditer(code):
                    line = source.count("\n", 0, match.start()) + 1
                    try:
                        body = self._function_body(source, code, match)
                    except ValueError as error:
                        errors.append(f"{path}:{line}: {error}")
                        continue
                    body_code = RustSource.mask_non_code(body)
                    for attribute_array in re.finditer(
                        r"\bfor\s*\(\s*[A-Za-z_]\w*\s*,\s*[A-Za-z_]\w*\s*\)\s*in\s*\[",
                        body_code,
                    ):
                        try:
                            entries = MetricEmissions.arguments(
                                body, body_code, attribute_array.end() - 1
                            )
                        except ValueError as error:
                            errors.append(f"{path}:{line}: {error}")
                            continue
                        for entry in entries:
                            entry_code = RustSource.mask_non_code(entry)
                            opening = entry_code.find("(")
                            if opening < 0:
                                errors.append(f"{path}:{line}: span constructor key tuple is invalid")
                                continue
                            try:
                                fields = MetricEmissions.arguments(entry, entry_code, opening)
                                key = self._literal_key(fields[0])
                            except (ValueError, IndexError) as error:
                                errors.append(f"{path}:{line}: {error}")
                                continue
                            span_count += 1
                            error = self._check(path, line, key, "spans")
                            if error:
                                errors.append(error)
                for match in self.INSERT.finditer(code):
                    line = source.count("\n", 0, match.start()) + 1
                    try:
                        arguments = MetricEmissions.arguments(source, code, match.end() - 1)
                        key = self._literal_key(arguments[0], owned=True)
                    except (ValueError, IndexError):
                        continue
                    span_count += 1
                    error = self._check(path, line, key, "spans")
                    if error:
                        errors.append(error)
        return errors, span_count, event_count


def main() -> int:
    try:
        emissions = MetricEmissions.load()
        sources = emissions.sources()
        errors, count, names = emissions.inspect(sources)
        errors.extend(emissions.helper_callers(sources))
        trace_attributes = TraceAttributeEmissions.load()
        trace_errors, span_count, event_count = trace_attributes.inspect(sources)
        errors.extend(trace_errors)
        alerts = (ROOT / "docs/operations/alerts.yml").read_text(encoding="utf-8")
        runbooks = (ROOT / "docs/operations/runbooks.md").read_text(encoding="utf-8")
        alert_errors, alert_count = emissions.inspect_alerts(alerts, runbooks)
        errors.extend(alert_errors)
        if not count:
            errors.append("production metric scan selected no emissions")
    except (OSError, ValueError, KeyError) as error:
        print(f"observability contract error: {error}", file=sys.stderr)
        return 1
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(
        f"Observability contract valid: {count} production emissions, {len(names)} metric names, "
        f"{span_count} span sites, {event_count} event sites, {alert_count} alert rules (all features)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
