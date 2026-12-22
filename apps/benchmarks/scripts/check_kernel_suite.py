#!/usr/bin/env python3
"""Run the PERF-17 kernel short suite behind an isolation gate.

`isolation` fails when the Cargo graph of `flektor-core` with the `kernel` feature (native, and the
`kernel-bindings` Wasm graph when `--wasm` is given) contains a first-party package outside the
allowed set, so a dependency on the runtime, Host, SDK, or a connector cannot enter silently.
`run` checks isolation, always rebuilds the example from the current source through `cargo run`
(a prebuilt binary is never reused, so the artifact cannot be stale), and validates the report:
every lane present, at least five batches, and a workload revision equal to the expected one.
It is a local suite, never part of CI.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Iterable

REPOSITORY = Path(__file__).resolve().parents[3]


class KernelSuite:
    ALLOWED_FIRST_PARTY = frozenset({"flektor-core", "flektor-contracts", "flektor-plugin-sdk"})
    FIRST_PARTY_PREFIX = "flektor"
    LANES = frozenset(
        {
            "compile",
            "chain",
            "branch-join",
            "expressions-json",
            "application-operations",
            "pending-input-accounting",
            "concurrent-runs",
        }
    )
    WORKLOAD_REVISION = 2
    MINIMUM_BATCHES = 5

    def graph_command(self, features: str, wasm: bool) -> list[str]:
        command = [
            "cargo", "tree", "-p", "flektor-core", "--features", features,
            "-e", "normal,build", "--prefix", "none",
        ]
        if wasm:
            command += ["--target", "wasm32-unknown-unknown"]
        return command

    def packages(self, tree: str) -> set[str]:
        return {line.split(" ", 1)[0] for line in tree.splitlines() if line.strip()}

    def violations(self, packages: Iterable[str]) -> list[str]:
        return sorted(
            name
            for name in packages
            if name.startswith(self.FIRST_PARTY_PREFIX) and name not in self.ALLOWED_FIRST_PARTY
        )

    def isolation(self, wasm: bool) -> int:
        graphs = [("kernel", False)] + ([("kernel-bindings", True)] if wasm else [])
        for features, target in graphs:
            result = subprocess.run(
                self.graph_command(features, target),
                cwd=REPOSITORY, capture_output=True, text=True, check=False,
            )
            if result.returncode != 0:
                print(f"kernel isolation gate could not read the {features} graph", file=sys.stderr)
                return 1
            excluded = self.violations(self.packages(result.stdout))
            if excluded:
                print(f"kernel isolation gate failed for {features}: {excluded}", file=sys.stderr)
                return 1
        print("kernel isolation gate: passed")
        return 0

    def validate(self, report: dict[str, Any]) -> list[str]:
        problems = []
        if report.get("workloadRevision") != self.WORKLOAD_REVISION:
            problems.append("workload revision does not match the expected revision")
        seen = {entry.get("lane") for entry in report.get("results", [])}
        missing = sorted(self.LANES - seen)
        if missing:
            problems.append(f"lanes missing from the report: {missing}")
        for entry in report.get("results", []):
            if entry.get("batches", 0) < self.MINIMUM_BATCHES:
                problems.append(f"{entry.get('lane')}/{entry.get('case')} has fewer than five batches")
            if not entry.get("microsPerIterationMedian", 0) > 0:
                problems.append(f"{entry.get('lane')}/{entry.get('case')} has no positive timing")
        if report.get("fiveMinuteTargetMet") is not True:
            problems.append("the five-minute target was missed")
        return problems

    def run(self, wasm: bool) -> int:
        if self.isolation(wasm) != 0:
            return 1
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "kernel-report.json"
            environment = {**os.environ, "FLEKTOR_KERNEL_BENCH_OUTPUT": str(output)}
            result = subprocess.run(
                ["cargo", "run", "--release", "-p", "flektor-core", "--features", "kernel",
                 "--example", "kernel_benchmark"],
                cwd=REPOSITORY, env=environment, check=False,
            )
            if result.returncode != 0 or not output.exists():
                print("kernel short suite failed to run", file=sys.stderr)
                return 1
            problems = self.validate(json.loads(output.read_text()))
        for problem in problems:
            print(f"kernel short suite: {problem}", file=sys.stderr)
        if not problems:
            print("kernel short suite: passed")
        return 1 if problems else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("isolation", "run"):
        commands.add_parser(name).add_argument("--wasm", action="store_true")
    arguments = parser.parse_args()
    suite = KernelSuite()
    if arguments.command == "isolation":
        return suite.isolation(arguments.wasm)
    return suite.run(arguments.wasm)


if __name__ == "__main__":
    sys.exit(main())
