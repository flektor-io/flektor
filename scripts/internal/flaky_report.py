#!/usr/bin/env python3
"""Report tests whose outcome differs across repeated `cargo test` runs."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Iterable


class FlakyDetector:
    """Compare libtest outcomes of the same suite executed several times with one seed."""

    RESULT_LINE = re.compile(r"^test (?P<name>\S+) \.\.\. (?P<outcome>ok|FAILED|ignored)\b")
    SCHEMA_VERSION = 1

    def __init__(self, runs: list[dict[str, str]]) -> None:
        self.runs = runs

    @classmethod
    def from_logs(cls, logs: Iterable[str]) -> "FlakyDetector":
        return cls([cls.parse(log) for log in logs])

    @classmethod
    def parse(cls, log: str) -> dict[str, str]:
        outcomes: dict[str, str] = {}
        for line in log.splitlines():
            match = cls.RESULT_LINE.match(line)
            if match:
                outcomes[match["name"]] = match["outcome"]
        return outcomes

    def flaky(self) -> list[dict]:
        """Tests whose observed result differs or is absent from a repeated run."""

        if not self.runs:
            return []
        names = set.union(*(set(run) for run in self.runs))
        report = []
        for name in sorted(names):
            outcomes = [run.get(name, "<missing>") for run in self.runs]
            if len(set(outcomes)) > 1:
                report.append({"test": name, "outcomes": outcomes})
        return report

    def report(self) -> dict:
        executed = len(set.union(*(set(run) for run in self.runs))) if self.runs else 0
        return {
            "schemaVersion": self.SCHEMA_VERSION,
            "runs": len(self.runs),
            "tests": executed,
            "flaky": self.flaky(),
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="one cargo test log per run")
    parser.add_argument("--output", type=Path, default=Path("target/flaky/flaky-report.json"))
    args = parser.parse_args()
    detector = FlakyDetector.from_logs(path.read_text(encoding="utf-8", errors="replace") for path in args.logs)
    report = detector.report()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"{report['tests']} tests over {report['runs']} runs; {len(report['flaky'])} flaky")
    for item in report["flaky"]:
        print(f"flaky: {item['test']} -> {', '.join(item['outcomes'])}", file=sys.stderr)
    if report["runs"] < 3 or report["tests"] == 0:
        print("the report needs at least three runs with observed tests", file=sys.stderr)
        return 1
    return 1 if report["flaky"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
