#!/usr/bin/env python3
"""Gate the allocation counts and growth slope of the B39 sequential stage lane (PERF-14).

The `decision_stages` lane runs the generated B39 workflow one execution at a time. Built with the
`alloc-count` feature it reports blocks and bytes allocated per execution, which do not depend on
the machine. `check` runs the lane at the sizes of `scripts/config/perf-gates.json` and fails when a
count exceeds its recorded baseline by more than the tolerance, or when the growth exponent between
the first and last size exceeds the recorded exponent by more than the slope tolerance. `record`
runs the same cells for several rounds and rewrites the baselines. It is a local suite, never part
of CI.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional, Protocol


REPOSITORY = Path(__file__).resolve().parents[3]
DEFAULT_CONFIG = REPOSITORY / "scripts" / "config" / "perf-gates.json"


class GateSettings:
    LANE = "decision_stages"
    FEATURES = "decision-workflow,stage-metrics,alloc-count"
    FEATURE_SET = "decision-workflow,stage-metrics,alloc-count"
    RESPONSE_BYTES = 10_240
    LATENCY_MS = "1"
    RATE = "25"
    CLIENTS = "25"
    SCHEMA_VERSION = 1
    METRICS = ("blocksPerExecution", "bytesPerExecution")


@dataclass(frozen=True)
class CellResult:
    nodes: int
    workload_digest: str
    blocks: float
    bytes: float
    dirty: bool

    def metric(self, name: str) -> float:
        return self.blocks if name == "blocksPerExecution" else self.bytes


class ReportReader:
    @staticmethod
    def parse(report: dict[str, Any], nodes: int) -> CellResult:
        if report.get("benchmark") != GateSettings.LANE:
            raise ValueError("the report is not the decision_stages lane")
        if report.get("profile") != "release":
            raise ValueError("the allocation gate requires a release report")
        if report.get("featureSet") != GateSettings.FEATURE_SET:
            raise ValueError("the allocation gate requires the alloc-count feature set")
        row = report.get("measurement")
        if not isinstance(row, dict) or row.get("nodes") != nodes:
            raise ValueError("the report does not describe the requested node count")
        if row.get("responseBytes") != GateSettings.RESPONSE_BYTES:
            raise ValueError("the report does not use the gate response size")
        allocations = row.get("allocations")
        if not isinstance(allocations, dict):
            raise ValueError("the report has no allocation counts")
        git = report.get("git")
        return CellResult(
            nodes=nodes,
            workload_digest=str(report["workloadDigest"]),
            blocks=float(allocations["blocksPerExecution"]),
            bytes=float(allocations["bytesPerExecution"]),
            dirty=bool(git.get("dirty")) if isinstance(git, dict) else True,
        )


class CellRunner(Protocol):
    def run(self, nodes: int, samples: int, warmup: int) -> dict[str, Any]: ...


class CargoCellRunner:
    def __init__(self, repository: Path = REPOSITORY) -> None:
        self.repository = repository

    def environment(self, nodes: int, samples: int, warmup: int) -> dict[str, str]:
        environment = dict(os.environ)
        environment.update(
            {
                "FLEKTOR_BENCH_LANE": GateSettings.LANE,
                "FLEKTOR_BENCH_NODES": str(nodes),
                "FLEKTOR_BENCH_RESPONSE_BYTES": str(GateSettings.RESPONSE_BYTES),
                "FLEKTOR_BENCH_RATE": GateSettings.RATE,
                "FLEKTOR_BENCH_CLIENTS": GateSettings.CLIENTS,
                "FLEKTOR_BENCH_HTTP_P50_MS": GateSettings.LATENCY_MS,
                "FLEKTOR_BENCH_HTTP_P95_MS": GateSettings.LATENCY_MS,
                "FLEKTOR_BENCH_HTTP_P99_MS": GateSettings.LATENCY_MS,
                "FLEKTOR_BENCH_STAGE_SAMPLES": str(samples),
                "FLEKTOR_BENCH_STAGE_WARMUP": str(warmup),
            }
        )
        return environment

    def command(self, output: Path) -> list[str]:
        return [
            "cargo",
            "run",
            "--release",
            "--locked",
            "-p",
            "flektor-app-benchmarks",
            "--features",
            GateSettings.FEATURES,
            "--bin",
            "decision_workflow_benchmark",
            "--",
            "--output",
            str(output),
        ]

    def run(self, nodes: int, samples: int, warmup: int) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / f"stages-{nodes}.json"
            subprocess.run(
                self.command(output),
                cwd=self.repository,
                env=self.environment(nodes, samples, warmup),
                check=True,
            )
            return json.loads(output.read_text())


@dataclass(frozen=True)
class GateConfig:
    tolerance: float
    slope_tolerance: float
    samples: int
    warmup: int
    cells: dict[int, dict[str, Any]]
    slope: dict[str, Any]

    @classmethod
    def load(cls, path: Path) -> "GateConfig":
        data = json.loads(path.read_text())
        if data.get("schemaVersion") != GateSettings.SCHEMA_VERSION:
            raise ValueError("unsupported perf-gates schema version")
        if data.get("lane") != GateSettings.LANE:
            raise ValueError("perf-gates lane mismatch")
        return cls(
            tolerance=float(data["tolerance"]),
            slope_tolerance=float(data["slopeTolerance"]),
            samples=int(data["samples"]),
            warmup=int(data["warmup"]),
            cells={int(nodes): cell for nodes, cell in data["cells"].items()},
            slope=data["slope"],
        )

    @property
    def node_counts(self) -> list[int]:
        return sorted(self.cells)


class SlopeCalculator:
    @staticmethod
    def exponent(low: float, high: float, low_nodes: int, high_nodes: int) -> float:
        return math.log(high / low) / math.log(high_nodes / low_nodes)


class GateEvaluator:
    def __init__(self, config: GateConfig) -> None:
        self.config = config

    def evaluate(self, results: dict[int, CellResult]) -> list[str]:
        failures: list[str] = []
        for nodes in self.config.node_counts:
            failures += self.check_cell(nodes, results[nodes])
        failures += self.check_slope(results)
        return failures

    def check_cell(self, nodes: int, result: CellResult) -> list[str]:
        baseline = self.config.cells[nodes]
        failures: list[str] = []
        if result.workload_digest != baseline["workloadDigest"]:
            failures.append(f"{nodes} nodes: the workload digest changed")
        for metric in GateSettings.METRICS:
            limit = baseline[metric] * (1 + self.config.tolerance)
            value = result.metric(metric)
            if value > limit:
                failures.append(
                    f"{nodes} nodes: {metric} {value:.0f} exceeds {limit:.0f} "
                    f"(baseline {baseline[metric]:.0f} plus {self.config.tolerance:.0%})"
                )
        return failures

    def check_slope(self, results: dict[int, CellResult]) -> list[str]:
        low = int(self.config.slope["fromNodes"])
        high = int(self.config.slope["toNodes"])
        failures: list[str] = []
        for metric in GateSettings.METRICS:
            exponent = SlopeCalculator.exponent(
                results[low].metric(metric), results[high].metric(metric), low, high
            )
            limit = float(self.config.slope[metric]) + self.config.slope_tolerance
            if exponent > limit:
                failures.append(
                    f"slope {low}->{high} nodes: {metric} exponent {exponent:.3f} exceeds {limit:.3f}"
                )
        return failures


class GateCampaign:
    def __init__(self, runner: CellRunner, samples: int, warmup: int) -> None:
        self.runner = runner
        self.samples = samples
        self.warmup = warmup

    def run_rounds(self, node_counts: list[int], rounds: int) -> list[dict[int, CellResult]]:
        return [
            {
                nodes: ReportReader.parse(
                    self.runner.run(nodes, self.samples, self.warmup), nodes
                )
                for nodes in node_counts
            }
            for _ in range(rounds)
        ]


class BaselineWriter:
    def __init__(self, tolerance: float, slope_tolerance: float, samples: int, warmup: int) -> None:
        self.tolerance = tolerance
        self.slope_tolerance = slope_tolerance
        self.samples = samples
        self.warmup = warmup

    def document(self, rounds: list[dict[int, CellResult]]) -> dict[str, Any]:
        node_counts = sorted(rounds[0])
        cells: dict[str, Any] = {}
        means: dict[int, CellResult] = {}
        for nodes in node_counts:
            samples = [round_results[nodes] for round_results in rounds]
            digests = {sample.workload_digest for sample in samples}
            if len(digests) != 1:
                raise ValueError(f"{nodes} nodes: the rounds disagree on the workload digest")
            blocks = sum(sample.blocks for sample in samples) / len(samples)
            size = sum(sample.bytes for sample in samples) / len(samples)
            means[nodes] = CellResult(nodes, digests.pop(), blocks, size, False)
            cells[str(nodes)] = {
                "workloadDigest": means[nodes].workload_digest,
                "blocksPerExecution": round(blocks, 1),
                "bytesPerExecution": round(size, 1),
                "roundSpread": {
                    metric: round(self.spread([s.metric(metric) for s in samples]), 5)
                    for metric in GateSettings.METRICS
                },
            }
        low, high = node_counts[0], node_counts[-1]
        slope: dict[str, Any] = {"fromNodes": low, "toNodes": high}
        for metric in GateSettings.METRICS:
            slope[metric] = round(
                SlopeCalculator.exponent(means[low].metric(metric), means[high].metric(metric), low, high),
                3,
            )
        return {
            "schemaVersion": GateSettings.SCHEMA_VERSION,
            "lane": GateSettings.LANE,
            "responseBytes": GateSettings.RESPONSE_BYTES,
            "samples": self.samples,
            "warmup": self.warmup,
            "tolerance": self.tolerance,
            "slopeTolerance": self.slope_tolerance,
            "rounds": len(rounds),
            "cells": cells,
            "slope": slope,
        }

    @staticmethod
    def spread(values: list[float]) -> float:
        return (max(values) - min(values)) / min(values)


class GateCommand:
    DEFAULT_NODES = (40, 80, 160, 320)

    def __init__(self, runner: Optional[CellRunner] = None) -> None:
        self.runner = runner or CargoCellRunner()

    def check(self, config_path: Path, rounds: int) -> int:
        config = GateConfig.load(config_path)
        campaign = GateCampaign(self.runner, config.samples, config.warmup)
        results = campaign.run_rounds(config.node_counts, rounds)
        failures: list[str] = []
        for round_results in results:
            failures += GateEvaluator(config).evaluate(round_results)
        for failure in dict.fromkeys(failures):
            print(f"FAIL {failure}", file=sys.stderr)
        print("allocation gate:", "failed" if failures else "passed")
        return 1 if failures else 0

    def record(
        self,
        config_path: Path,
        rounds: int,
        nodes: list[int],
        samples: int,
        warmup: int,
        allow_dirty: bool,
    ) -> int:
        campaign = GateCampaign(self.runner, samples, warmup)
        results = campaign.run_rounds(nodes, rounds)
        if not allow_dirty and any(cell.dirty for round_results in results for cell in round_results.values()):
            print("refusing to record a dirty tree; commit first or pass --allow-dirty", file=sys.stderr)
            return 1
        document = BaselineWriter(0.10, 0.10, samples, warmup).document(results)
        config_path.write_text(json.dumps(document, indent=2) + "\n")
        print(f"recorded {config_path}")
        return 0


class ArgumentFactory:
    @staticmethod
    def parser() -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
        commands = parser.add_subparsers(dest="command", required=True)
        check = commands.add_parser("check")
        check.add_argument("--rounds", type=int, default=1)
        record = commands.add_parser("record")
        record.add_argument("--rounds", type=int, default=2)
        record.add_argument("--nodes", type=int, nargs="+", default=list(GateCommand.DEFAULT_NODES))
        record.add_argument("--samples", type=int, default=50)
        record.add_argument("--warmup", type=int, default=5)
        record.add_argument("--allow-dirty", action="store_true")
        return parser


def main(argv: Optional[list[str]] = None) -> int:
    arguments = ArgumentFactory.parser().parse_args(argv)
    command = GateCommand()
    if arguments.command == "check":
        return command.check(arguments.config, arguments.rounds)
    return command.record(
        arguments.config,
        arguments.rounds,
        arguments.nodes,
        arguments.samples,
        arguments.warmup,
        arguments.allow_dirty,
    )


if __name__ == "__main__":
    sys.exit(main())
