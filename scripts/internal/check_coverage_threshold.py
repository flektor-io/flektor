#!/usr/bin/env python3
"""Fail when global or per-component executable-line coverage is below its minimum.

Reads the cargo-llvm-cov JSON export and scripts/config/coverage-targets.json. Each component is
measured on its own (covered lines / executable lines over all of its files), so a high figure in
one component cannot hide a low one in another. The global minimum (`minimumGlobalLinePercent`)
is a ratchet raised by hand when coverage improves. `coverage-summary.json` records the global and
per-component figures so a later run can report the trend against the last `main` summary.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Optional

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TARGETS = REPOSITORY_ROOT / "scripts" / "config" / "coverage-targets.json"
DEFAULT_REPORT = REPOSITORY_ROOT / "target" / "coverage" / "coverage.json"


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    expression = ""
    index = 0
    while index < len(pattern):
        if pattern.startswith("**/", index):
            expression += "(?:.*/)?"
            index += 3
        elif pattern.startswith("**", index):
            expression += ".*"
            index += 2
        elif pattern[index] == "*":
            expression += "[^/]*"
            index += 1
        else:
            expression += re.escape(pattern[index])
            index += 1
    return re.compile(f"^{expression}$")


def relative_filename(filename: str, root: Path) -> str:
    # Absorbed SDK modules can appear as sdk/rust/src/../... in LLVM exports.
    path = Path(filename).resolve()
    try:
        return path.relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def measure(report: dict, component: dict, root: Path) -> dict:
    patterns = [glob_to_regex(pattern) for pattern in component["include"]]
    excluded = [glob_to_regex(pattern) for pattern in component.get("exclude", [])]
    files = []
    for entry in report["data"][0]["files"]:
        name = relative_filename(entry["filename"], root)
        if any(pattern.match(name) for pattern in patterns) and not any(pattern.match(name) for pattern in excluded):
            lines = entry["summary"]["lines"]
            files.append((name, lines["covered"], lines["count"]))
    covered = sum(item[1] for item in files)
    count = sum(item[2] for item in files)
    percent = 100.0 * covered / count if count else 0.0
    return {
        "name": component["name"],
        "files": files,
        "covered": covered,
        "count": count,
        "percent": percent,
    }


def evaluate(report: dict, targets: dict, root: Path = REPOSITORY_ROOT) -> tuple[list[dict], list[str]]:
    minimum = float(targets["minimumLinePercent"])
    results = []
    errors = []
    for component in targets["components"]:
        result = measure(report, component, root)
        results.append(result)
        if not result["files"]:
            errors.append(f"{result['name']}: no instrumented files matched {component['include']}")
        elif result["percent"] <= minimum:
            errors.append(
                f"{result['name']}: {result['percent']:.2f}% "
                f"({result['covered']}/{result['count']} lines) must exceed {minimum:.2f}%"
            )
    return results, errors


class CoverageTrend:
    """Difference between two coverage summaries, in percentage points."""

    def __init__(self, current: dict, previous: Optional[dict]) -> None:
        self.current = current
        self.previous = previous

    def rows(self) -> list[tuple[str, float, Optional[float]]]:
        """Name, current percent, and delta against the previous summary (None when unknown)."""

        before = {}
        if self.previous is not None:
            before = {item["name"]: item["percent"] for item in self.previous.get("components", [])}
            before["global"] = self.previous["global"]["percent"]
        entries = [("global", self.current["global"]["percent"])]
        entries += [(item["name"], item["percent"]) for item in self.current["components"]]
        return [
            (name, percent, percent - before[name] if name in before else None)
            for name, percent in entries
        ]

    def markdown(self) -> str:
        if self.previous is None:
            heading = "No previous `main` summary was available; this run is the new reference."
        else:
            heading = "Change against the last `main` coverage summary."
        lines = [
            "### Line coverage trend",
            "",
            heading,
            "",
            "| Scope | Coverage | Change |",
            "| --- | --- | --- |",
        ]
        for name, percent, delta in self.rows():
            change = "n/a" if delta is None else f"{delta:+.2f} pp"
            lines.append(f"| {name} | {percent:.2f}% | {change} |")
        return "\n".join(lines) + "\n"


class CoverageGate:
    """Global and per-component line-coverage gate over one llvm-cov export."""

    SCHEMA_VERSION = 1

    def __init__(self, report: dict, targets: dict, root: Path = REPOSITORY_ROOT) -> None:
        self.report = report
        self.targets = targets
        self.root = root
        self.results, self.component_errors = evaluate(report, targets, root)

    def global_totals(self) -> tuple[int, int]:
        lines = self.report["data"][0].get("totals", {}).get("lines")
        if lines is not None:
            return int(lines["covered"]), int(lines["count"])
        files = [entry["summary"]["lines"] for entry in self.report["data"][0]["files"]]
        return sum(item["covered"] for item in files), sum(item["count"] for item in files)

    def global_percent(self) -> float:
        covered, count = self.global_totals()
        return 100.0 * covered / count if count else 0.0

    def component_percent(self, name: str) -> float:
        for result in self.results:
            if result["name"] == name:
                return result["percent"]
        raise KeyError(name)

    def errors(self) -> list[str]:
        errors = list(self.component_errors)
        minimum = self.targets.get("minimumGlobalLinePercent")
        if minimum is not None and self.global_percent() <= float(minimum):
            covered, count = self.global_totals()
            errors.insert(
                0,
                f"global: {self.global_percent():.2f}% ({covered}/{count} lines) "
                f"must exceed {float(minimum):.2f}%",
            )
        return errors

    def summary(self) -> dict:
        covered, count = self.global_totals()
        return {
            "schemaVersion": self.SCHEMA_VERSION,
            "global": {"percent": self.global_percent(), "covered": covered, "count": count},
            "components": [
                {
                    "name": result["name"],
                    "percent": result["percent"],
                    "covered": result["covered"],
                    "count": result["count"],
                }
                for result in self.results
            ],
        }

    def trend(self, previous: Optional[dict]) -> CoverageTrend:
        return CoverageTrend(self.summary(), previous)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--targets", type=Path, default=DEFAULT_TARGETS)
    parser.add_argument("--verbose", action="store_true", help="print per-file figures")
    parser.add_argument("--summary-output", type=Path, help="write coverage-summary.json here")
    parser.add_argument("--previous", type=Path, help="coverage-summary.json of the last main run")
    parser.add_argument("--step-summary", type=Path, help="append the trend table to this file")
    args = parser.parse_args()

    report = json.loads(args.report.read_text(encoding="utf-8"))
    targets = json.loads(args.targets.read_text(encoding="utf-8"))
    gate = CoverageGate(report, targets)
    print(f"global: {gate.global_percent():.2f}%")
    for result in gate.results:
        print(
            f"{result['name']}: {result['percent']:.2f}% "
            f"({result['covered']}/{result['count']} lines, {len(result['files'])} files)"
        )
        if args.verbose:
            for name, covered, count in sorted(result["files"]):
                share = 100.0 * covered / count if count else 0.0
                print(f"    {share:6.2f}%  {covered}/{count}  {name}")
    if args.summary_output:
        args.summary_output.write_text(json.dumps(gate.summary(), indent=2) + "\n", encoding="utf-8")
    previous = None
    if args.previous and args.previous.is_file():
        previous = json.loads(args.previous.read_text(encoding="utf-8"))
    trend = gate.trend(previous).markdown()
    print(trend)
    if args.step_summary:
        with args.step_summary.open("a", encoding="utf-8") as handle:
            handle.write(trend)
    errors = gate.errors()
    if errors:
        for error in errors:
            print(f"coverage error: {error}", file=sys.stderr)
        return 1
    print(f"All components exceed {targets['minimumLinePercent']:.2f}% line coverage.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
