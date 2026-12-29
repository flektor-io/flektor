import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HARNESS_DIR = ROOT / "apps/benchmarks/duration-model"
sys.path.insert(0, str(HARNESS_DIR))

from duration_model import DurationTable, HarnessError


class DurationModelTests(unittest.TestCase):
    def test_campaign_arguments_generate_a_duration_table_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "durations.json"
            result = subprocess.run(
                [
                    sys.executable, str(HARNESS_DIR / "duration_model.py"),
                    "--mean", "1.5", "--std", "0.25", "--seed", "42", "--count", "5",
                    "--minimum", "1", "--maximum", "2", "--rate", "1", "--output", str(output),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            document = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(document["durationsMs"], [1040, 1806, 1434, 1377, 1502])
            self.assertEqual(len(document["durationSeeds"]), 5)

    def test_duration_table_is_deterministic_bounded_and_checksummed(self):
        # Arrange
        inputs = (5.0, 1.0, 424242, 1000, 0.0, 11.0)

        # Act
        first = DurationTable.create(*inputs)
        second = DurationTable.create(*inputs)

        # Assert
        self.assertEqual(first.durations_ms, second.durations_ms)
        self.assertEqual(first.checksum(), second.checksum())
        self.assertTrue(all(0 <= duration <= 11000 for duration in first.durations_ms))

    def test_effective_moments_measure_truncation_and_table_distribution(self):
        # Arrange
        table = DurationTable.create(1.0, 0.5, 17, 50_000, 0.0, 4.0)

        # Act
        moments = table.effective_moments()

        # Assert
        self.assertTrue(moments["truncationRelevant"])
        self.assertGreater(moments["truncatedMeanSeconds"], moments["nominalMeanSeconds"])
        self.assertLess(abs(moments["tableMeanSeconds"] - moments["truncatedMeanSeconds"]), 0.02)

    def test_sizing_uses_effective_mean_and_reports_the_first_limit(self):
        # Arrange
        table = DurationTable.create(5.0, 1.0, 42, 100, 0.0, 11.0)

        # Act
        sizing = table.sizing(1000, {"resultSessions": 4096, "workerConcurrency": 10000})

        # Assert
        self.assertGreater(sizing.p999_in_flight, 4096)
        self.assertEqual(sizing.first_limit, "resultSessions")
        self.assertGreaterEqual(sizing.max_vus, sizing.pre_allocated_vus)

    def test_duration_model_rejects_invalid_bounds_and_non_finite_values(self):
        # Arrange
        invalid = [
            (1.0, 0.2, 1, 10, 2.0, 1.0),
            (1.0, float("nan"), 1, 10, 0.0, 2.0),
            (1.0, 0.2, 1, 0, 0.0, 2.0),
            (100.0, 0.1, 1, 10, 0.0, 1.0),
        ]

        # Act
        errors = 0
        for arguments in invalid:
            with self.assertRaises(HarnessError):
                DurationTable.create(*arguments)
            errors += 1

        # Assert
        self.assertEqual(errors, len(invalid))
