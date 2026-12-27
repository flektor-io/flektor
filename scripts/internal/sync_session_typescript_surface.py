#!/usr/bin/env python3
"""Synchronize TypeScript session inventory rows from compiler-backed test output."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from sync_session_rust_surface import replace_current_surface_rows


ROOT = Path(__file__).resolve().parents[2]
INVENTORY_PATH = ROOT / "sdk/metadata/inventory/session-inventory.json"
LANGUAGE_ORDER = ("rust", "typescript")


class SessionSurfaceSyncError(ValueError):
    pass


class TypeScriptSessionSurfaceSynchronizer:
    def __init__(self, inventory_path: Path = INVENTORY_PATH):
        self.inventory_path = inventory_path

    def synchronize(self, test_output: Path) -> int:
        try:
            source = self.inventory_path.read_text(encoding="utf-8")
            inventory = json.loads(source)
            generated_rows = json.loads(test_output.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise SessionSurfaceSyncError(f"session surface input cannot be read: {error}") from error
        if not isinstance(generated_rows, list) or not generated_rows:
            raise SessionSurfaceSyncError("TypeScript test output must contain a non-empty row list")
        if any(
            not isinstance(row, list)
            or len(row) != 7
            or not all(isinstance(value, str) for value in row)
            or row[0] != "typescript"
            for row in generated_rows
        ):
            raise SessionSurfaceSyncError("TypeScript test output contains an invalid surface row")
        identifiers = [(row[1], row[2], row[3]) for row in generated_rows]
        if len(set(identifiers)) != len(identifiers):
            raise SessionSurfaceSyncError("TypeScript test output contains duplicate surface rows")

        surface = inventory["currentSurface"]
        existing = surface["rows"]
        rows_by_language = {language: [] for language in LANGUAGE_ORDER}
        old_typescript = []
        for row in existing:
            if row[0] in LANGUAGE_ORDER and row[0] != "typescript":
                rows_by_language[row[0]].append(row)
            elif row[0] == "typescript":
                old_typescript.append(row)
        generated_by_id = {(row[1], row[2], row[3]): row for row in generated_rows}
        for row in old_typescript:
            generated = generated_by_id.pop((row[1], row[2], row[3]), None)
            if generated is not None:
                rows_by_language["typescript"].append(generated)
        rows_by_language["typescript"].extend(generated_by_id.values())
        rows = [row for language in LANGUAGE_ORDER for row in rows_by_language[language]]
        surface["rows"] = rows
        total = len(rows)
        updated = replace_current_surface_rows(source, rows)
        if updated != source:
            self.inventory_path.write_text(updated, encoding="utf-8")
        return total


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path, help="JSON rows emitted by the TypeScript surface test")
    parser.add_argument("--inventory", type=Path, default=INVENTORY_PATH)
    arguments = parser.parse_args()
    try:
        total = TypeScriptSessionSurfaceSynchronizer(arguments.inventory).synchronize(arguments.input)
    except (OSError, KeyError, SessionSurfaceSyncError, json.JSONDecodeError) as error:
        print(f"session TypeScript surface synchronization failed: {error}", file=sys.stderr)
        return 1
    print(f"Synchronized TypeScript session surface rows ({total} current rows).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
