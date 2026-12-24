import importlib.util
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "apps/benchmarks/scripts/check-sustained.py"
SPEC = importlib.util.spec_from_file_location("check_sustained", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
check_sustained = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_sustained)


def report():
    return {
        "git": {"dirty": True},
        "measurements": [{
            "steadyStateSeconds": 1800,
            "generatorRateLimited": False,
            "offeredRequests": 1000,
            "rejectedRequests": 0,
            "successesByMeasurementThird": [1000, 990, 960],
            "process": {"rssSamples": [
                {"elapsedSeconds": second, "rssBytes": 1_000_000 + second}
                for second in range(0, 1801, 30)
            ]},
        }],
    }


class SustainedLoadTests(unittest.TestCase):
    def test_complete_stable_window_passes_both_limits(self):
        result = check_sustained.evaluate(report())
        self.assertTrue(result["rssPlateau"])
        self.assertTrue(result["throughputStable"])
        self.assertEqual(result["rssSamplesInLastHalf"], 31)

    def test_rss_growth_and_throughput_drop_are_reported(self):
        value = report()
        value["measurements"][0]["successesByMeasurementThird"][2] = 900
        value["measurements"][0]["process"]["rssSamples"][-1]["rssBytes"] = 2_000_000
        result = check_sustained.evaluate(value)
        self.assertFalse(result["rssPlateau"])
        self.assertFalse(result["throughputStable"])

    def test_a_client_that_rejects_requests_limits_the_generator(self):
        value = report()
        value["measurements"][0]["rejectedRequests"] = 10
        self.assertTrue(check_sustained.evaluate(value)["generatorRateLimited"])

    def test_missing_coverage_is_rejected(self):
        value = report()
        value["measurements"][0]["process"]["rssSamples"] = value["measurements"][0]["process"]["rssSamples"][::2]
        with self.assertRaisesRegex(ValueError, "gap"):
            check_sustained.evaluate(value)

    def test_window_shorter_than_30_minutes_or_empty_throughput_is_rejected(self):
        value = report()
        value["measurements"][0]["steadyStateSeconds"] = 1799
        with self.assertRaisesRegex(ValueError, "1800"):
            check_sustained.evaluate(value)
        value = report()
        value["measurements"][0]["successesByMeasurementThird"][0] = 0
        with self.assertRaisesRegex(ValueError, "no successful"):
            check_sustained.evaluate(value)


if __name__ == "__main__":
    unittest.main()
