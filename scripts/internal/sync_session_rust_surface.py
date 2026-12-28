#!/usr/bin/env python3

"""Synchronize the Rust session surface rows from the SDK all-features API snapshot."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
INVENTORY_PATH = ROOT / "sdk/metadata/inventory/session-inventory.json"
API_PATH = ROOT / "api/public-api/flektor-sdk/all-features.txt"
API_RELATIVE_PATH = "api/public-api/flektor-sdk/all-features.txt"
SESSION_OWNERS = frozenset(
    {
        "Flektor",
        "FlektorBuilder",
        "ScopedFlektor",
        "Workflows",
        "Executions",
        "Events",
        "Activations",
        "Plugins",
        "Diagnostics",
        "ExecutionHandle",
        "NodeTestHandle",
        "PromiseOperations",
        "Schedules",
    }
)
OWNER_SOURCE_PATHS = {
    "ExecutionHandle": "sdk/rust/src/client/handle.rs",
    "NodeTestHandle": "sdk/rust/src/client/node_test.rs",
}
PUBLIC_DECLARATIONS = (
    "pub fn ",
    "pub async fn ",
    "pub const fn ",
    "pub struct ",
    "pub enum ",
    "pub trait ",
    "pub type ",
    "pub use ",
)


def public_declaration(line: str) -> str | None:
    """Return the public declaration after any rustdoc-rendered leading attributes."""
    declaration = line
    while declaration.startswith("#["):
        depth = 0
        end = None
        for index, character in enumerate(declaration[1:], start=1):
            if character == "[":
                depth += 1
            elif character == "]":
                depth -= 1
                if depth == 0:
                    end = index + 1
                    break
        if end is None:
            return None
        declaration = declaration[end:].lstrip()
    return declaration if declaration.startswith(PUBLIC_DECLARATIONS) else None


def api_surface(lines: list[str]) -> set[tuple[str, ...]]:
    surface: set[tuple[str, ...]] = set()
    for raw_line in lines:
        line = public_declaration(raw_line) or raw_line
        if "flektor_sdk::" in line:
            path = line.split("flektor_sdk::", 1)[1]
            if path.startswith("client::"):
                path = path.removeprefix("client::")
            if line.startswith("pub struct "):
                owner = path.split("<", 1)[0]
                if owner in SESSION_OWNERS:
                    surface.add(("type", owner))
            elif line.startswith(("pub fn ", "pub async fn ")) and "::" in path:
                owner_path, signature = path.split("::", 1)
                owner = owner_path.split("<", 1)[0]
                method = signature.split("<", 1)[0].split("(", 1)[0]
                if owner in SESSION_OWNERS:
                    surface.add(("method", owner, method))
        declaration = public_declaration(raw_line)
        if declaration is not None:
            surface.add(("api", declaration))
    return surface


def row_identifier(row: list[str]) -> tuple[str, ...]:
    language, kind, owner, symbol, *_ = row
    if symbol.startswith(PUBLIC_DECLARATIONS):
        return ("api", symbol)
    if kind == "type":
        return ("type", symbol)
    return ("method", owner, symbol)


def route_for_declaration(symbol: str) -> str:
    path = symbol
    if "flektor_sdk::" in symbol:
        path = symbol.split("flektor_sdk::", 1)[1]
    else:
        return "integration.rust.api"

    first_segment = path.split("::", 1)[0].split("<", 1)[0]
    return f"integration.rust.{first_segment}"


def rust_declaration_row(symbol: str) -> list[str]:
    function = symbol.startswith(("pub fn ", "pub async fn ", "pub const fn "))
    digest = hashlib.sha256(symbol.encode()).hexdigest()[:16]
    return [
        "rust",
        "method" if function else "type",
        "",
        symbol,
        API_RELATIVE_PATH,
        route_for_declaration(symbol),
        f"surface.rust.api.{digest}",
    ]


def synchronize_rows(inventory: dict[str, Any], api_lines: list[str]) -> int:
    surface = inventory["currentSurface"]
    rows = surface["rows"]
    expected = api_surface(api_lines)
    existing: dict[tuple[str, ...], list[str]] = {}
    non_rust = []
    old_rust = []
    for row in rows:
        if row[0] == "rust":
            old_rust.append(row)
            existing[row_identifier(row)] = row
        else:
            non_rust.append(row)

    rust_rows = [row for row in old_rust if row_identifier(row) in expected]
    for row in rust_rows:
        owner = row[3] if row[1] == "type" else row[2]
        source_path = OWNER_SOURCE_PATHS.get(owner)
        if source_path is not None and row[1] != "api":
            row[4] = source_path
    present = {row_identifier(row) for row in rust_rows}
    new_declarations = sorted(
        key[1] for key in expected if key[0] == "api" and key not in present
    )
    rust_rows.extend(rust_declaration_row(symbol) for symbol in new_declarations)
    for identifier in expected:
        if identifier[0] != "api" and identifier not in present:
            raise ValueError(f"SDK API snapshot contains an untracked session method or type: {identifier}")

    surface["rows"] = [*rust_rows, *non_rust]
    return len(old_rust) - len(present.intersection(existing))


def replace_current_surface_rows(source: str, rows: list[list[str]]) -> str:
    marker = '"currentSurface": {'
    start = source.index(marker)
    rows_marker = '"rows": ['
    rows_start = source.index(rows_marker, start) + len(rows_marker)
    depth = 1
    in_string = False
    escaped = False
    index = rows_start
    while depth:
        character = source[index]
        if in_string:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                in_string = False
        elif character == '"':
            in_string = True
        elif character == "[":
            depth += 1
        elif character == "]":
            depth -= 1
        index += 1

    replacement = "\n" + ",\n".join(
        "      " + json.dumps(row, ensure_ascii=False, indent=2).replace("\n", "\n      ")
        for row in rows
    ) + "\n    ]"
    return source[:rows_start] + replacement + source[index:]


def main() -> int:
    source = INVENTORY_PATH.read_text(encoding="utf-8")
    inventory = json.loads(source)
    removed = synchronize_rows(inventory, API_PATH.read_text(encoding="utf-8").splitlines())
    updated = replace_current_surface_rows(source, inventory["currentSurface"]["rows"])
    if updated == source:
        print("Rust session surface matches the all-features API snapshot.")
        return 0
    INVENTORY_PATH.write_text(updated, encoding="utf-8")
    print(f"Synchronized Rust session surface rows (removed {removed} stale rows).")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"session surface synchronization failed: {error}", file=sys.stderr)
        raise SystemExit(1)
