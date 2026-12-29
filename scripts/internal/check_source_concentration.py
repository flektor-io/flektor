from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
BUDGET_PATH = ROOT / "scripts/config/source-concentration.json"
IGNORED_PARTS = {".claude", ".git", "target", "vendor", "vendors", ".generated"}


class ConcentrationError(ValueError):
    """The source concentration budget is malformed."""


def production_sources(root: Path) -> list[Path]:
    return sorted(
        path
        for path in root.rglob("*.rs")
        if not (set(path.relative_to(root).parts) & IGNORED_PARTS)
        and "tests" not in path.relative_to(root).parts
        and "test" not in path.name.lower()
    )


def source_sizes(root: Path, threshold: int) -> dict[str, int]:
    result: dict[str, int] = {}
    for path in production_sources(root):
        lines = len(path.read_text(encoding="utf-8").splitlines())
        if lines >= threshold:
            result[path.relative_to(root).as_posix()] = lines
    return result


def check_budget(root: Path, budget: dict[str, Any]) -> list[str]:
    if set(budget) != {"schemaVersion", "thresholdLines", "files"}:
        raise ConcentrationError("budget fields differ from the source concentration schema")
    if budget["schemaVersion"] != 1:
        raise ConcentrationError("unsupported source concentration schema version")
    threshold = budget["thresholdLines"]
    files = budget["files"]
    if not isinstance(threshold, int) or isinstance(threshold, bool) or threshold < 1:
        raise ConcentrationError("thresholdLines must be a positive integer")
    if not isinstance(files, dict):
        raise ConcentrationError("files must be an object")

    for path, entry in files.items():
        if not isinstance(path, str) or not path or Path(path).is_absolute() or ".." in Path(path).parts:
            raise ConcentrationError(f"invalid source path in budget: {path!r}")
        if not isinstance(entry, dict) or set(entry) != {"lines", "reason"}:
            raise ConcentrationError(f"invalid budget entry for {path}")
        if not isinstance(entry["lines"], int) or entry["lines"] < threshold:
            raise ConcentrationError(f"budget line count is below the threshold for {path}")
        if not isinstance(entry["reason"], str) or not entry["reason"].strip():
            raise ConcentrationError(f"budget reason is missing for {path}")

    observed = source_sizes(root, threshold)
    errors: list[str] = []
    for path, lines in sorted(observed.items()):
        entry = files.get(path)
        if entry is None:
            errors.append(
                f"{path} has {lines} lines and crosses the {threshold}-line threshold without a reason"
            )
        elif lines > entry["lines"]:
            errors.append(
                f"{path} grew from {entry['lines']} to {lines} lines; review its split or update the reasoned baseline"
            )
    return errors


def load_budget(path: Path = BUDGET_PATH) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ConcentrationError(f"could not load source concentration budget: {error}") from error
    if not isinstance(value, dict):
        raise ConcentrationError("source concentration budget must be an object")
    return value


def main() -> int:
    try:
        errors = check_budget(ROOT, load_budget())
    except ConcentrationError as error:
        print(f"source concentration: {error}", file=sys.stderr)
        return 1
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    budget = load_budget()
    print(
        f"Source concentration: {len(budget['files'])} recorded files; "
        f"{budget['thresholdLines']}-line threshold."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
