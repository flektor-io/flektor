#!/usr/bin/env python3
"""Report whether each scheduled control has a current successful run.

The control table in `.github/WORKFLOWS.md` is the only list of controls and intervals. Run results
are read from GitHub on demand and are never written into the repository.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Mapping, Sequence


ROOT = Path(__file__).resolve().parents[2]
TABLE_PATH = ROOT / ".github/WORKFLOWS.md"
TABLE_START = "<!-- control-table:start -->"
TABLE_END = "<!-- control-table:end -->"
# Pull request runs audit a proposed change, so they say nothing about the default branch.
RECEIPT_EVENTS = frozenset({"push", "schedule", "workflow_dispatch"})
# GitHub can start a scheduled run late.
SCHEDULER_GRACE = timedelta(days=1)


@dataclass(frozen=True)
class Control:
    workflow: str
    triggers: frozenset[str]
    interval: str

    @property
    def max_age(self) -> timedelta:
        match = re.fullmatch(r"(\d+) days?", self.interval)
        if match is None:
            raise ValueError(f"{self.workflow}: a scheduled control needs an interval in days")
        return timedelta(days=int(match.group(1)))


@dataclass(frozen=True)
class Receipt:
    run_id: int
    revision: str
    started_at: datetime
    conclusion: str


def parse_controls(markdown: str) -> list[Control]:
    table = markdown.split(TABLE_START, 1)[1].split(TABLE_END, 1)[0]
    controls = []
    # The first two lines are the header and its separator.
    for line in table.strip().splitlines()[2:]:
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        triggers = frozenset(item.strip() for item in cells[1].split(","))
        controls.append(Control(cells[0].strip("`"), triggers, cells[4]))
    return controls


def latest_success(runs: Iterable[Mapping[str, object]]) -> Receipt | None:
    """Return the newest successful run; skipped, cancelled and failed runs never count."""
    receipts = [
        Receipt(
            int(run["id"]),
            str(run["head_sha"]),
            datetime.fromisoformat(str(run["run_started_at"]).replace("Z", "+00:00")),
            str(run["conclusion"]),
        )
        for run in runs
        if run.get("conclusion") == "success" and run.get("event") in RECEIPT_EVENTS
    ]
    return max(receipts, key=lambda receipt: receipt.started_at, default=None)


def is_current(control: Control, receipt: Receipt | None, now: datetime) -> bool:
    return receipt is not None and now - receipt.started_at <= control.max_age + SCHEDULER_GRACE


def fetch_runs(repository: str, workflow: str) -> list[dict[str, object]]:
    path = f"repos/{repository}/actions/workflows/{workflow}/runs?branch=main&status=success&per_page=100"
    result = subprocess.run(["gh", "api", path], check=True, capture_output=True, text=True)
    return json.loads(result.stdout)["workflow_runs"]


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repository", default="flektor-io/flektor")
    options = parser.parse_args(arguments)
    now = datetime.now(timezone.utc)
    status = 0
    for control in parse_controls(TABLE_PATH.read_text(encoding="utf-8")):
        if "schedule" not in control.triggers:
            continue
        receipt = latest_success(fetch_runs(options.repository, control.workflow))
        state = "current" if is_current(control, receipt, now) else "pending"
        status = status if state == "current" else 1
        detail = (
            f"run {receipt.run_id}, {receipt.revision}, {receipt.started_at.isoformat()}, {receipt.conclusion}"
            if receipt
            else "no successful run"
        )
        print(f"{control.workflow}: {state} ({detail})")
    return status


if __name__ == "__main__":
    sys.exit(main())
