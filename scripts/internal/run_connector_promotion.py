#!/usr/bin/env python3
"""Run one connector's promotion targets and prove that the selected tests executed."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

from check_connector_promotion import ROOT, matrix


RESULT_PATTERN = re.compile(
    r"^test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"\d+ measured; \d+ filtered out; finished in ",
    re.MULTILINE,
)
LOG_NAME = "promotion.log"
Execute = Callable[[list[str]], tuple[int, str]]


def execute_cargo(command: list[str]) -> tuple[int, str]:
    lines = []
    with subprocess.Popen(
        command,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
    ) as process:
        for line in process.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            lines.append(line)
    return process.returncode, "".join(lines)


def targets(entry: dict) -> list[str]:
    return [entry["testTarget"], *entry.get("additionalTestTargets", [])]


def cargo_command(entry: dict, target: str, harness_arguments: list[str]) -> list[str]:
    command = ["cargo", "test", "--package", entry["cargoPackage"]]
    if entry["features"]:
        command += ["--features", ",".join(entry["features"])]
    return [*command, "--test", target, "--locked", "--", *harness_arguments]


def invoke(command: list[str], evidence: Path, execute: Execute) -> tuple[int, str]:
    status, output = execute(command)
    with (evidence / LOG_NAME).open("a", encoding="utf-8") as log:
        log.write(f"$ {' '.join(command)}\n{output}")
    return status, output


def discover_target(entry: dict, target: str, evidence: Path, execute: Execute) -> int:
    """Return how many tests the selection holds, without running any of them."""
    arguments = ["--list"]
    if entry.get("includeIgnored"):
        arguments.append("--ignored")
    expected = entry.get("testFilter")
    if expected:
        arguments.append(expected)
    status, output = invoke(cargo_command(entry, target, arguments), evidence, execute)
    if status != 0:
        raise ValueError(f"{target}: discovery exited with status {status}")
    selected = [
        line.removesuffix(": test") for line in output.splitlines() if line.endswith(": test")
    ]
    if expected and selected != [expected]:
        raise ValueError(f"{target}: expected only {expected}, discovery selected {selected}")
    if not selected:
        raise ValueError(f"{target}: discovery selected no tests")
    return len(selected)


def run_target(entry: dict, target: str, evidence: Path, execute: Execute) -> None:
    selected = discover_target(entry, target, evidence, execute)
    arguments = ["--nocapture"]
    if entry.get("includeIgnored"):
        arguments.append("--ignored")
    if entry.get("testFilter"):
        arguments += ["--exact", entry["testFilter"]]
    status, output = invoke(cargo_command(entry, target, arguments), evidence, execute)
    results = RESULT_PATTERN.findall(output)
    if len(results) != 1:
        raise ValueError(
            f"{target}: expected one harness result line, found {len(results)} "
            f"(process status {status}); inspect {LOG_NAME}"
        )
    passed, failed, ignored = (int(value) for value in results[0])
    counts = {
        "selected": selected,
        "executed": passed + failed,
        "ignored": ignored,
        "failed": failed,
    }
    (evidence / f"{target}.counts.json").write_text(json.dumps(counts) + "\n", encoding="utf-8")
    with (evidence / "summary.txt").open("a", encoding="utf-8") as summary:
        fields = " ".join(f"{name}={value}" for name, value in counts.items())
        summary.write(f"target={target} {fields}\n")
    if failed:
        raise ValueError(f"{target}: {failed} tests failed")
    if status != 0:
        raise ValueError(f"{target}: test process exited with status {status}")
    if not passed or passed + ignored != selected:
        raise ValueError(f"{target}: selected {selected} tests but executed {passed}")
    if entry.get("testFilter") and ignored:
        raise ValueError(f"{target}: the selected test was not executed")


def discover(entry: dict, evidence: Path, execute: Execute = execute_cargo) -> None:
    evidence.mkdir(parents=True, exist_ok=True)
    for target in targets(entry):
        discover_target(entry, target, evidence, execute)


def run(entry: dict, evidence: Path, execute: Execute = execute_cargo) -> None:
    """Run every target, so that a failure in one does not hide another's evidence."""
    evidence.mkdir(parents=True, exist_ok=True)
    failures = []
    for target in targets(entry):
        try:
            run_target(entry, target, evidence, execute)
        except ValueError as error:
            failures.append(str(error))
    if failures:
        raise ValueError("; ".join(failures))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("discover", "run"))
    parser.add_argument("--package-id", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    options = parser.parse_args()
    try:
        entry = next(
            (value for value in matrix() if value["packageId"] == options.package_id), None
        )
        if entry is None:
            raise ValueError(f"{options.package_id} is not in the promotion matrix")
        {"discover": discover, "run": run}[options.action](entry, options.evidence)
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
