import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

GATE_SPEC = importlib.util.spec_from_file_location(
    "check_allocation_gate", Path(__file__).with_name("check_allocation_gate.py")
)
GATE = importlib.util.module_from_spec(GATE_SPEC)
sys.modules["check_allocation_gate"] = GATE
GATE_SPEC.loader.exec_module(GATE)

DIGEST = "sha256:aaaa"
BASELINE = {40: (1_000.0, 100_000.0), 80: (2_900.0, 290_000.0), 160: (8_000.0, 800_000.0)}


def report(nodes, blocks, size, *, digest=DIGEST, dirty=False, allocations=True):
    return {
        "benchmark": "decision_stages",
        "profile": "release",
        "featureSet": "decision-workflow,stage-metrics,alloc-count",
        "workloadDigest": digest,
        "git": {"dirty": dirty},
        "measurement": {
            "nodes": nodes,
            "responseBytes": 10_240,
            "allocations": {"blocksPerExecution": blocks, "bytesPerExecution": size}
            if allocations
            else None,
        },
    }


def config_document(tolerance=0.10, slope_tolerance=0.10):
    cells = {
        str(nodes): {
            "workloadDigest": DIGEST,
            "blocksPerExecution": blocks,
            "bytesPerExecution": size,
        }
        for nodes, (blocks, size) in BASELINE.items()
    }
    low, high = BASELINE[40], BASELINE[160]
    return {
        "schemaVersion": 1,
        "lane": "decision_stages",
        "samples": 50,
        "warmup": 5,
        "tolerance": tolerance,
        "slopeTolerance": slope_tolerance,
        "cells": cells,
        "slope": {
            "fromNodes": 40,
            "toNodes": 160,
            "blocksPerExecution": GATE.SlopeCalculator.exponent(low[0], high[0], 40, 160),
            "bytesPerExecution": GATE.SlopeCalculator.exponent(low[1], high[1], 40, 160),
        },
    }


def write_config(directory, **options):
    path = Path(directory) / "perf-gates.json"
    path.write_text(json.dumps(config_document(**options)))
    return path


class FakeRunner:
    def __init__(self, scale=None, dirty=False):
        self.scale = scale or {}
        self.dirty = dirty
        self.calls = []

    def run(self, nodes, samples, warmup):
        self.calls.append((nodes, samples, warmup))
        blocks, size = BASELINE[nodes]
        factor = self.scale.get(nodes, 1.0)
        return report(nodes, blocks * factor, size * factor, dirty=self.dirty)


def parsed(factor_by_nodes=None):
    factors = factor_by_nodes or {}
    return {
        nodes: GATE.CellResult(nodes, DIGEST, blocks * factors.get(nodes, 1.0), size * factors.get(nodes, 1.0), False)
        for nodes, (blocks, size) in BASELINE.items()
    }


class ReportReaderTests(unittest.TestCase):
    def test_reads_the_per_execution_counts(self):
        # Arrange
        source = report(40, 1_234.5, 98_765.0)

        # Act
        result = GATE.ReportReader.parse(source, 40)

        # Assert
        self.assertEqual((result.blocks, result.bytes, result.dirty), (1_234.5, 98_765.0, False))

    def test_rejects_a_report_without_allocation_counts(self):
        # Arrange
        source = report(40, 1.0, 1.0, allocations=False)

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "no allocation counts"):
            GATE.ReportReader.parse(source, 40)

    def test_rejects_another_node_count(self):
        # Arrange
        source = report(80, 1.0, 1.0)

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "node count"):
            GATE.ReportReader.parse(source, 40)

    def test_rejects_a_report_without_the_counting_feature(self):
        # Arrange
        source = report(40, 1.0, 1.0)
        source["featureSet"] = "decision-workflow,stage-metrics"

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "alloc-count"):
            GATE.ReportReader.parse(source, 40)


class GateEvaluatorTests(unittest.TestCase):
    def evaluator(self, **options):
        with tempfile.TemporaryDirectory() as directory:
            return GATE.GateEvaluator(GATE.GateConfig.load(write_config(directory, **options)))

    def test_passes_the_recorded_baseline(self):
        # Arrange
        evaluator = self.evaluator()

        # Act
        failures = evaluator.evaluate(parsed())

        # Assert
        self.assertEqual(failures, [])

    def test_passes_inside_the_tolerance(self):
        # Arrange
        evaluator = self.evaluator()

        # Act
        failures = evaluator.evaluate(parsed({40: 1.09, 80: 1.09, 160: 1.09}))

        # Assert
        self.assertEqual(failures, [])

    def test_fails_above_the_tolerance(self):
        # Arrange
        evaluator = self.evaluator()

        # Act
        failures = evaluator.evaluate(parsed({80: 1.11}))

        # Assert
        self.assertEqual(len(failures), 2)
        self.assertTrue(all("80 nodes" in failure for failure in failures))

    def test_fails_on_an_injected_per_activation_clone(self):
        # Arrange
        evaluator = self.evaluator()

        # Act
        failures = evaluator.evaluate(parsed({40: 1.0, 80: 1.4, 160: 2.2}))

        # Assert
        self.assertTrue(any("slope 40->160" in failure for failure in failures))
        self.assertTrue(any("160 nodes" in failure for failure in failures))

    def test_fails_on_slope_alone_when_cells_are_loose(self):
        # Arrange
        evaluator = self.evaluator(tolerance=1.0)

        # Act
        failures = evaluator.evaluate(parsed({160: 1.9}))

        # Assert
        self.assertEqual(len(failures), 2)
        self.assertTrue(all(failure.startswith("slope") for failure in failures))

    def test_fails_when_the_workload_digest_changes(self):
        # Arrange
        evaluator = self.evaluator()
        results = parsed()
        results[40] = GATE.CellResult(40, "sha256:bbbb", 1_000.0, 100_000.0, False)

        # Act
        failures = evaluator.evaluate(results)

        # Assert
        self.assertEqual(failures, ["40 nodes: the workload digest changed"])


class BaselineWriterTests(unittest.TestCase):
    def test_records_means_spread_and_slope(self):
        # Arrange
        rounds = [
            {n: GATE.CellResult(n, DIGEST, b * 0.99, s * 0.99, False) for n, (b, s) in BASELINE.items()},
            {n: GATE.CellResult(n, DIGEST, b * 1.01, s * 1.01, False) for n, (b, s) in BASELINE.items()},
        ]

        # Act
        document = GATE.BaselineWriter(0.10, 0.10, 50, 5).document(rounds)

        # Assert
        self.assertEqual(document["cells"]["40"]["blocksPerExecution"], 1000.0)
        self.assertAlmostEqual(document["cells"]["40"]["roundSpread"]["blocksPerExecution"], 0.0202, places=4)
        self.assertEqual(document["slope"]["fromNodes"], 40)
        self.assertEqual(document["slope"]["toNodes"], 160)
        self.assertAlmostEqual(document["slope"]["blocksPerExecution"], 1.5, places=2)

    def test_rejects_rounds_that_disagree_on_the_digest(self):
        # Arrange
        first = {40: GATE.CellResult(40, DIGEST, 1.0, 1.0, False)}
        second = {40: GATE.CellResult(40, "sha256:bbbb", 1.0, 1.0, False)}

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "digest"):
            GATE.BaselineWriter(0.10, 0.10, 50, 5).document([first, second])


class GateCommandTests(unittest.TestCase):
    def run_check(self, runner, rounds=1):
        with tempfile.TemporaryDirectory() as directory:
            path = write_config(directory)
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                return GATE.GateCommand(runner).check(path, rounds)

    def test_check_passes_for_the_baseline(self):
        # Arrange
        runner = FakeRunner()

        # Act
        code = self.run_check(runner)

        # Assert
        self.assertEqual(code, 0)
        self.assertEqual([call[0] for call in runner.calls], [40, 80, 160])

    def test_check_fails_for_a_regression(self):
        # Arrange
        runner = FakeRunner(scale={160: 1.5})

        # Act
        code = self.run_check(runner)

        # Assert
        self.assertEqual(code, 1)

    def test_record_writes_the_document(self):
        # Arrange
        runner = FakeRunner()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "perf-gates.json"

            # Act
            with redirect_stdout(io.StringIO()):
                code = GATE.GateCommand(runner).record(path, 2, [40, 80, 160], 50, 5, False)

            # Assert
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(path.read_text())["rounds"], 2)
            self.assertEqual(len(runner.calls), 6)

    def test_record_refuses_a_dirty_tree(self):
        # Arrange
        runner = FakeRunner(dirty=True)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "perf-gates.json"

            # Act
            with redirect_stderr(io.StringIO()):
                code = GATE.GateCommand(runner).record(path, 1, [40, 160], 50, 5, False)

            # Assert
            self.assertEqual(code, 1)
            self.assertFalse(path.exists())


class CargoCellRunnerTests(unittest.TestCase):
    def test_environment_selects_the_stage_lane(self):
        # Arrange
        runner = GATE.CargoCellRunner(Path("."))

        # Act
        environment = runner.environment(160, 50, 5)

        # Assert
        self.assertEqual(environment["FLEKTOR_BENCH_LANE"], "decision_stages")
        self.assertEqual(environment["FLEKTOR_BENCH_NODES"], "160")
        self.assertEqual(environment["FLEKTOR_BENCH_STAGE_SAMPLES"], "50")
        self.assertEqual(environment["FLEKTOR_BENCH_HTTP_P99_MS"], "1")

    def test_command_builds_the_counting_feature_set(self):
        # Arrange
        runner = GATE.CargoCellRunner(Path("."))

        # Act
        command = runner.command(Path("out.json"))

        # Assert
        self.assertIn("decision-workflow,stage-metrics,alloc-count", command)
        self.assertIn("--locked", command)


if __name__ == "__main__":
    unittest.main()
