#!/usr/bin/env python3
"""Keep the embedded Control authorization inventory aligned with its Rust API."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONTROL_SOURCE = ROOT / "hosting/src/embedded_host/control/mod.rs"
TEST_SOURCE = ROOT / "hosting/src/embedded_host/control/tests.rs"
INVENTORY = ROOT / "docs/security/control-authorization.md"
PERMISSION_SOURCE = ROOT / "engine/host-api/src/ports/authorization.rs"
INHERENT_OPERATIONS = (
    "register_code_workflow_enabled",
    "submit_control_for_batch_recovery",
    "submit_control_as_actor",
)
MECHANISMS = frozenset({"D"})


class InventoryError(ValueError):
    """Raised when an operation inventory is stale or malformed."""


def _raw_string_end(source: str, start: int) -> int | None:
    """Return the end of a Rust raw string starting at start, if present."""
    marker_start = start
    if source.startswith("br", start):
        marker_start += 1
    elif source.startswith("rb", start):
        marker_start += 1
    elif source[start] != "r":
        return None
    quote = source.find('"', marker_start + 1)
    if quote < 0 or any(char != "#" for char in source[marker_start + 1 : quote]):
        return None
    hashes = quote - marker_start - 1
    closing = '"' + "#" * hashes
    end = source.find(closing, quote + 1)
    return len(source) if end < 0 else end + len(closing)


def _quoted_end(source: str, start: int, quote: str) -> int:
    index = start + 1
    escaped = False
    while index < len(source):
        char = source[index]
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == quote:
            return index + 1
        index += 1
    return len(source)


def _char_literal_end(source: str, start: int) -> int | None:
    """Return the end of a Rust char literal, leaving lifetimes untouched."""
    cursor = start + 1
    if cursor >= len(source):
        return None
    if source[cursor] == "\\":
        cursor += 1
        if cursor >= len(source):
            return None
        if source.startswith("u{", cursor):
            closing = source.find("}", cursor + 2)
            if closing < 0:
                return None
            cursor = closing + 1
        elif source[cursor] == "x":
            cursor += 3
        else:
            cursor += 1
    else:
        cursor += 1
    return cursor + 1 if cursor < len(source) and source[cursor] == "'" else None


def _matching_brace(source: str, opening: int) -> int:
    """Find a Rust closing brace while ignoring comments and string/char literals."""
    depth = 0
    index = opening
    while index < len(source):
        if source.startswith("//", index):
            newline = source.find("\n", index + 2)
            index = len(source) if newline < 0 else newline + 1
            continue
        if source.startswith("/*", index):
            index += 2
            comment_depth = 1
            while index < len(source) and comment_depth:
                if source.startswith("/*", index):
                    comment_depth += 1
                    index += 2
                elif source.startswith("*/", index):
                    comment_depth -= 1
                    index += 2
                else:
                    index += 1
            continue
        raw_end = _raw_string_end(source, index)
        if raw_end is not None:
            index = raw_end
            continue
        if source[index] == '"':
            index = _quoted_end(source, index, '"')
            continue
        if source[index] == "'":
            char_end = _char_literal_end(source, index)
            if char_end is not None:
                index = char_end
                continue
        if source[index] == "{":
            depth += 1
        elif source[index] == "}":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    raise InventoryError("ControlHost implementation has unmatched braces")


def trait_operations(source: str) -> list[str]:
    match = re.search(r"\bimpl\s+ControlHost\s+for\s+EmbeddedControlHost\b", source)
    if match is None:
        raise InventoryError("impl ControlHost for EmbeddedControlHost was not found")
    opening = source.find("{", match.end())
    if opening < 0:
        raise InventoryError("ControlHost implementation has no opening brace")
    closing = _matching_brace(source, opening)
    body = source[opening + 1 : closing]
    return re.findall(r"(?m)^\s*async\s+fn\s+(\w+)\s*\(", body)


def table_rows(document: str, heading: str) -> list[dict[str, str]]:
    start = document.find(heading)
    if start < 0:
        raise InventoryError(f"authorization inventory section is missing: {heading}")
    end = document.find("\n## ", start + len(heading))
    section = document[start:] if end < 0 else document[start:end]
    rows: list[dict[str, str]] = []
    for line in section.splitlines():
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if not cells or cells[0].lower() == "operation" or set(cells[0]) <= {"-", ":"}:
            continue
        if len(cells) != 6:
            raise InventoryError(f"inventory row must have six columns: {line}")
        operation = cells[0].strip("`")
        rows.append(
            {
                "operation": operation,
                "mechanism": cells[1].strip("`").strip(),
                "credential": cells[2],
                "scope": cells[3],
                "authorization": cells[4],
                "effect": cells[5],
            }
        )
    return rows


def test_operations(source: str) -> list[str]:
    match = re.search(
        r"const\s+CONTROL_AUTHENTICATION_OPERATIONS\s*:\s*&\[&str\]\s*=\s*&\[(?P<body>.*?)\];",
        source,
        re.S,
    )
    if match is None:
        raise InventoryError("Control authentication test operation list was not found")
    return re.findall(r'"([A-Za-z_][A-Za-z_0-9]*)"', match.group("body"))


def permission_strings(source: str) -> set[str]:
    return set(re.findall(r'=>\s*"([a-z][a-z0-9_.-]*)"', source))


def _check_order(label: str, expected: list[str], actual: list[str]) -> list[str]:
    if expected == actual:
        return []
    missing = [operation for operation in expected if operation not in actual]
    stale = [operation for operation in actual if operation not in expected]
    if not missing and not stale:
        return [f"{label} operation order differs from source"]
    return [f"{label} operation coverage differs; missing={missing}, stale={stale}"]


def validate_inventory(
    trait_source_operations: list[str],
    inherent_source_operations: list[str],
    tested_operations: list[str],
    trait_rows: list[dict[str, str]],
    inherent_rows: list[dict[str, str]],
    valid_permissions: set[str],
) -> list[str]:
    errors: list[str] = []
    trait_names = [row["operation"] for row in trait_rows]
    inherent_names = [row["operation"] for row in inherent_rows]
    errors.extend(_check_order("ControlHost inventory", trait_source_operations, trait_names))
    errors.extend(_check_order("inherent control inventory", inherent_source_operations, inherent_names))
    errors.extend(_check_order("authentication test", trait_source_operations, tested_operations))

    for row in [*trait_rows, *inherent_rows]:
        name = row["operation"]
        mechanism = row["mechanism"]
        if not mechanism:
            errors.append(f"{name} has an empty authentication mechanism")
        elif mechanism not in MECHANISMS:
            errors.append(f"{name} has an unknown authentication mechanism: {mechanism}")
        if row["credential"] != "verified control identity":
            errors.append(f"{name} does not use the verified Control identity")
        if "identity-bound" not in row["scope"]:
            errors.append(f"{name} does not bind authorization to its requested scope")
        permission_cell = row["authorization"]
        if not re.search(r"\byes\s*:", permission_cell):
            errors.append(f"{name} has no common authorization permission")
            continue
        permissions = re.findall(r"`([^`]+)`", permission_cell)
        if not permissions:
            permission_match = re.search(r"\byes\s*:\s*([a-z][a-z0-9_.-]*)", permission_cell)
            permissions = [] if permission_match is None else [permission_match.group(1)]
        for permission in permissions:
            if permission not in valid_permissions:
                errors.append(f"{name} names unknown AuthorizationPort permission: {permission}")
    return errors


def repository_errors() -> list[str]:
    control_source = CONTROL_SOURCE.read_text(encoding="utf-8")
    inventory_document = INVENTORY.read_text(encoding="utf-8")
    tests_source = TEST_SOURCE.read_text(encoding="utf-8")
    permission_source = PERMISSION_SOURCE.read_text(encoding="utf-8")

    for operation in INHERENT_OPERATIONS:
        if re.search(rf"\bfn\s+{re.escape(operation)}\s*\(", control_source) is None:
            raise InventoryError(f"listed inherent control entry point no longer exists: {operation}")

    trait_rows = table_rows(inventory_document, "## `ControlHost` trait operations")
    inherent_rows = table_rows(inventory_document, "## Inherent control entry points")
    return validate_inventory(
        trait_operations(control_source),
        list(INHERENT_OPERATIONS),
        test_operations(tests_source),
        trait_rows,
        inherent_rows,
        permission_strings(permission_source),
    )


def main() -> int:
    try:
        errors = repository_errors()
    except (InventoryError, OSError) as error:
        print(f"control authorization inventory: {error}", file=sys.stderr)
        return 1
    if errors:
        print("control authorization inventory failed:", file=sys.stderr)
        for error in errors:
            print(f"- {error}", file=sys.stderr)
        return 1
    print("embedded Control authorization inventory matches its implementation and tests")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
