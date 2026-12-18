from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from flaky_report import FlakyDetector


def log(*results: tuple[str, str]) -> str:
    return "running tests\n" + "\n".join(f"test {name} ... {outcome}" for name, outcome in results) + "\n"


class FlakyDetectorTests(unittest.TestCase):
    def test_flaky_detector_reports_tests_with_different_outcomes_across_runs(self) -> None:
        # Arrange
        detector = FlakyDetector.from_logs(
            [
                log(("a::stable", "ok"), ("a::flaky", "ok"), ("a::broken", "FAILED")),
                log(("a::stable", "ok"), ("a::flaky", "FAILED"), ("a::broken", "FAILED")),
                log(("a::stable", "ok"), ("a::flaky", "ok"), ("a::broken", "FAILED")),
            ]
        )

        # Act
        flaky = detector.flaky()

        # Assert
        self.assertEqual(flaky, [{"test": "a::flaky", "outcomes": ["ok", "FAILED", "ok"]}])

    def test_consistently_passing_or_failing_tests_are_not_flaky(self) -> None:
        # Arrange
        detector = FlakyDetector.from_logs(
            [log(("a::pass", "ok"), ("a::fail", "FAILED"), ("a::skip", "ignored"))] * 3
        )

        # Act
        report = detector.report()

        # Assert
        self.assertEqual(report["flaky"], [])
        self.assertEqual(report["runs"], 3)
        self.assertEqual(report["tests"], 3)

    def test_a_test_missing_from_one_run_is_reported_as_inconsistent(self) -> None:
        # Arrange
        detector = FlakyDetector.from_logs(
            [log(("a::x", "ok"), ("a::y", "ok")), log(("a::x", "ok"))]
        )

        # Act
        flaky = detector.flaky()

        # Assert
        self.assertEqual(
            flaky,
            [{"test": "a::y", "outcomes": ["ok", "<missing>"]}],
        )

    def test_no_runs_report_nothing(self) -> None:
        # Arrange
        detector = FlakyDetector([])

        # Act
        report = detector.report()

        # Assert
        self.assertEqual(report, {"schemaVersion": 1, "runs": 0, "tests": 0, "flaky": []})


if __name__ == "__main__":
    unittest.main()
