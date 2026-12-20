#!/usr/bin/env python3
"""Render the JSON-lines step timings written by `scripts/internal/timing.sh` as a table."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Iterable


class TimingSummary:
    """Ordered step durations with their status and the total elapsed time."""

    def __init__(self, steps: Iterable[dict]) -> None:
        self.steps = list(steps)

    @classmethod
    def read(cls, path: Path) -> "TimingSummary":
        steps = []
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if not line.strip():
                continue
            try:
                step = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"{path}:{number} is not valid JSON: {error}") from error
            if not {"step", "status", "seconds"} <= step.keys():
                raise ValueError(f"{path}:{number} is missing step, status, or seconds")
            steps.append(step)
        return cls(steps)

    def total_seconds(self) -> int:
        return sum(int(step["seconds"]) for step in self.steps)

    def slowest(self) -> dict | None:
        return max(self.steps, key=lambda step: int(step["seconds"]), default=None)

    def markdown(self, heading: str = "Step durations") -> str:
        lines = [f"### {heading}", "", "| Step | Status | Duration |", "| --- | --- | --- |"]
        lines += [
            f"| {step['step']} | {step['status']} | {int(step['seconds'])} s |"
            for step in self.steps
        ]
        lines.append(f"| **total** | | {self.total_seconds()} s |")
        return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timings", type=Path, default=Path("target/timings.json"))
    parser.add_argument("--heading", default="Step durations")
    args = parser.parse_args()
    if not args.timings.is_file():
        print(f"no timings recorded at {args.timings}", file=sys.stderr)
        return 0
    sys.stdout.write(TimingSummary.read(args.timings).markdown(args.heading))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
