import importlib.util
import sys
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "check_kernel_suite", Path(__file__).with_name("check_kernel_suite.py")
)
SUITE = importlib.util.module_from_spec(SPEC)
sys.modules["check_kernel_suite"] = SUITE
SPEC.loader.exec_module(SUITE)


def report(**overrides):
    lanes = sorted(SUITE.KernelSuite.LANES)
    value = {
        "workloadRevision": 1,
        "fiveMinuteTargetMet": True,
        "results": [
            {"lane": lane, "case": "case", "batches": 5, "microsPerIterationMedian": 1.0}
            for lane in lanes
        ],
    }
    value.update(overrides)
    return value


class KernelSuiteTests(unittest.TestCase):
    def setUp(self):
        self.suite = SUITE.KernelSuite()

    def test_allowed_graph_has_no_violation(self):
        # Arrange
        tree = "flektor-core v0.1.0\nflektor-contracts v0.1.0\nserde v1.0.0\n"

        # Act
        found = self.suite.violations(self.suite.packages(tree))

        # Assert
        self.assertEqual(found, [])

    def test_runtime_in_the_graph_is_a_violation(self):
        # Arrange
        tree = "flektor-core v0.1.0\nflektor-runtime v0.1.0\nflektor-host v0.1.0\n"

        # Act
        found = self.suite.violations(self.suite.packages(tree))

        # Assert
        self.assertEqual(found, ["flektor-host", "flektor-runtime"])

    def test_a_complete_report_passes_validation(self):
        # Arrange
        data = report()

        # Act
        problems = self.suite.validate(data)

        # Assert
        self.assertEqual(problems, [])

    def test_a_stale_workload_revision_is_rejected(self):
        # Arrange
        data = report(workloadRevision=0)

        # Act
        problems = self.suite.validate(data)

        # Assert
        self.assertEqual(len(problems), 1)
        self.assertIn("workload revision", problems[0])

    def test_a_missing_lane_and_short_batches_are_rejected(self):
        # Arrange
        data = report()
        data["results"] = [dict(data["results"][0], batches=2)]

        # Act
        problems = self.suite.validate(data)

        # Assert
        self.assertTrue(any("lanes missing" in problem for problem in problems))
        self.assertTrue(any("fewer than five batches" in problem for problem in problems))


if __name__ == "__main__":
    unittest.main()
