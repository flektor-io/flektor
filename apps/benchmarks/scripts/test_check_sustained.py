import importlib.util
from pathlib import Path
import unittest

CHECKER_SPEC = importlib.util.spec_from_file_location(
    "check_sustained", Path(__file__).with_name("check-sustained.py")
)
CHECKER = importlib.util.module_from_spec(CHECKER_SPEC)
CHECKER_SPEC.loader.exec_module(CHECKER)
evaluate = CHECKER.evaluate


def report(
    *, seconds=1800, rss_delta=4, third_counts=None, generator_limited=False, rejected=0
):
    sample_count = int(seconds / 2 / 30) + 1
    rss_samples = [
        {"elapsedSeconds": seconds / 2 + 30 * index, "rssBytes": 1_000 + rss_delta * (index % 2)}
        for index in range(sample_count)
    ]
    rss_samples[-1]["elapsedSeconds"] = seconds
    return {
        "git": {"dirty": True},
        "measurements": [
            {
                "steadyStateSeconds": seconds,
                "process": {"rssSamples": rss_samples},
                "successesByMeasurementThird": third_counts or [100, 99, 96],
                "generatorRateLimited": generator_limited,
                "offeredRequests": 1000,
                "rejectedRequests": rejected,
            }
        ],
    }


class SustainedLoadCheckerTests(unittest.TestCase):
    def test_accepts_stable_1800_second_candidate(self):
        result = evaluate(report())

        self.assertTrue(result["rssPlateau"])
        self.assertTrue(result["throughputStable"])
        self.assertFalse(result["generatorRateLimited"])
        self.assertEqual(result["steadyStateSeconds"], 1800)

    def test_rejects_a_window_below_1800_seconds(self):
        with self.assertRaisesRegex(ValueError, "at least 1800 seconds"):
            evaluate(report(seconds=1799))

    def test_rejects_throughput_drop_over_five_percent(self):
        result = evaluate(report(third_counts=[100, 95, 94]))

        self.assertFalse(result["throughputStable"])

    def test_rejects_generator_rate_limiting(self):
        result = evaluate(report(generator_limited=True))

        self.assertTrue(result["rssPlateau"])
        self.assertTrue(result["throughputStable"])
        self.assertTrue(result["generatorRateLimited"])

    def test_treats_client_pool_rejections_as_generator_limiting(self):
        result = evaluate(report(rejected=10))

        self.assertEqual(result["clientPoolRejectionRatio"], 0.01)
        self.assertTrue(result["generatorRateLimited"])


if __name__ == "__main__":
    unittest.main()
