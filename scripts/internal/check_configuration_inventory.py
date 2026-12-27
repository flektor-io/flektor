#!/usr/bin/env python3
"""Run the classified Rust configuration inventory gate."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

from configuration_inventory import (
    ROOT,
    ConfigurationInventory,
    InventoryError,
    InventoryRow,
    runtime_registry_entries,
)
from rust_production_scanner import RustProductionScanner, ScannedConstant

INVENTORY_PATH = ROOT / "scripts/internal/configuration-inventory.json"

def previous_inventory_rows() -> list[InventoryRow] | None:
    base = comparison_base()
    result = subprocess.run(
        ["git", "show", f"{base}:{INVENTORY_PATH.relative_to(ROOT).as_posix()}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    try:
        document = json.loads(result.stdout)
        return [InventoryRow.from_dict(row) for row in document["rows"]]
    except (json.JSONDecodeError, KeyError, InventoryError) as error:
        raise InventoryError(f"cannot load committed inventory baseline: {error}") from error


def comparison_base() -> str:
    requested_base = os.environ.get("FLEKTOR_BASE_SHA")
    if requested_base:
        result = subprocess.run(
            ["git", "rev-parse", "--verify", requested_base],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            return result.stdout.strip()
    base_branch = os.environ.get("GITHUB_BASE_REF")
    if base_branch:
        result = subprocess.run(
            ["git", "merge-base", "HEAD", f"origin/{base_branch}"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            return result.stdout.strip()
        parent = subprocess.run(
            ["git", "rev-parse", "HEAD^"], cwd=ROOT, capture_output=True, text=True, check=False
        )
        if parent.returncode == 0:
            return parent.stdout.strip()
    return "HEAD"


def changed_paths_since(base: str) -> set[str]:
    result = subprocess.run(
        ["git", "diff", "--name-only", base], cwd=ROOT, capture_output=True, text=True, check=False
    )
    paths = set(result.stdout.splitlines()) if result.returncode == 0 else set()
    untracked = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if untracked.returncode == 0:
        paths.update(untracked.stdout.splitlines())
    return paths


def evidence_sources(root: Path = ROOT) -> dict[str, str]:
    sources: dict[str, str] = {}
    for path in root.rglob("*.rs"):
        relative = path.relative_to(root).as_posix()
        parts = set(path.parts)
        if parts & {"target", ".git", "vendor", "vendors"} or relative.startswith("scripts/"):
            continue
        source = path.read_text(encoding="utf-8")
        if (
            "test" in path.name.lower()
            or "tests" in path.parts
            or "tests" in path.stem.lower()
            or re.search(r"#\[(?:tokio::)?test\]", source)
        ):
            sources[relative] = source
    return sources


def main() -> int:
    try:
        inventory = ConfigurationInventory.load(INVENTORY_PATH)
        scanned = RustProductionScanner().scan()
        base = comparison_base()
        previous = previous_inventory_rows()
        registry = runtime_registry_entries()
        errors = inventory.check(
            scanned,
            registry_keys=set(registry),
            registry_metadata=registry,
            previous_rows=previous,
            evidence_sources=evidence_sources(),
            changed_paths=changed_paths_since(base),
        )
    except InventoryError as error:
        print(f"configuration inventory: {error}", file=sys.stderr)
        return 1
    print(
        f"Configuration inventory: {len(inventory.rows())} rows; "
        f"{inventory.heuristic_count()} heuristic."
    )
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    print(
        f"Scanned {len(scanned)} Rust production constants and operational literals; "
        "all inventory rules pass."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
