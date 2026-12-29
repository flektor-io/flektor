import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
GUARD_PATH = REPOSITORY_ROOT / "apps/benchmarks/scripts/check_perf12_cpu_guard.py"
SPEC = importlib.util.spec_from_file_location("perf12_cpu_guard", GUARD_PATH)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load PERF-12 CPU guard")
GUARD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GUARD)


def report(process_cpu_millis: int = 196_000) -> dict:
    return {
        "benchmark": "decision_load",
        "profile": "release",
        "allocator": "jemalloc",
        "targetTriple": "aarch64-unknown-linux-gnu",
        "host": {"httpDestination": {"maxConcurrent": 64, "requestsPerSecond": 0}},
        "measurements": [
            {
                "lane": "decision_load",
                "nodesRequested": 120,
                "responseBytes": 10_240,
                "targetRateCallsPerSecond": 10,
                "clientPool": 20,
                "vcpus": 4,
                "generatorRateLimited": False,
                "errorCount": 0,
                "rejectedRequests": 0,
                "successCount": 1_000,
                "process": {
                    "cpuMillis": process_cpu_millis,
                    "threadCpuMillisByName": {"bench-client": 200},
                    "clientThreads": 2,
                },
            }
        ],
    }


class Perf12CpuGuardTests(unittest.TestCase):
    def test_accepts_the_reference_b39_cell_below_the_cpu_budget(self) -> None:
        result = GUARD.assess(report())

        self.assertEqual(result["successes"], 1_000)
        self.assertAlmostEqual(result["host_runtime_upper_bound_cpu_seconds_per_success"], 0.1958)
        self.assertAlmostEqual(result["guard_limit_cpu_seconds_per_success"], 0.23496)

    def test_rejects_a_cpu_regression_above_the_twenty_percent_budget(self) -> None:
        with self.assertRaisesRegex(ValueError, "CPU regression"):
            GUARD.assess(report(process_cpu_millis=240_000))

    def test_rejects_a_different_workload(self) -> None:
        candidate = report()
        candidate["measurements"][0]["nodesRequested"] = 80

        with self.assertRaisesRegex(ValueError, "nodesRequested=120"):
            GUARD.assess(candidate)

    def test_rejects_default_http_destination_limits(self) -> None:
        candidate = report()
        candidate["host"]["httpDestination"]["requestsPerSecond"] = None

        with self.assertRaisesRegex(ValueError, "no destination spacing"):
            GUARD.assess(candidate)

    def test_rejects_host_errors(self) -> None:
        candidate = report()
        candidate["measurements"][0]["errorCount"] = 1

        with self.assertRaisesRegex(ValueError, "zero Host errors"):
            GUARD.assess(candidate)

    def test_rejects_generator_shortfall(self) -> None:
        candidate = report()
        candidate["measurements"][0]["successCount"] = 449

        with self.assertRaisesRegex(ValueError, "at least 450 successes"):
            GUARD.assess(candidate)


if __name__ == "__main__":
    unittest.main()
