import copy
import importlib.util
import json
import sys
import tempfile
import types
import unittest
from collections import namedtuple
from pathlib import Path

STRESS_SPEC = importlib.util.spec_from_file_location(
    "run_stress", Path(__file__).with_name("run_stress.py")
)
STRESS = importlib.util.module_from_spec(STRESS_SPEC)
sys.modules[STRESS_SPEC.name] = STRESS
STRESS_SPEC.loader.exec_module(STRESS)

Disk = namedtuple("Disk", "total used free")


class ReportBuilder:
    def step(
        self,
        rate,
        *,
        success_ratio=1.0,
        p99_ms=80,
        errors=0,
        rejected=0,
        throttled=0,
        periods=1000,
        cpu_millis=None,
        generator_limited=False,
        seconds=120,
    ):
        offered = rate * seconds
        successes = int(offered * success_ratio)
        row = {
            "targetRateCallsPerSecond": rate,
            "offeredRequests": offered,
            "rejectedRequests": rejected,
            "offeredRateCallsPerSecond": float(rate),
            "generatorRateLimited": generator_limited,
            "measurementWallSeconds": float(seconds),
            "successCount": successes,
            "errorCount": errors,
            "successfulEngineOverhead": {
                "p50Nanos": 20_000_000,
                "p95Nanos": 50_000_000,
                "p99Nanos": p99_ms * 1_000_000,
            },
            "process": {
                "cpuMillis": cpu_millis if cpu_millis is not None else successes * 20,
                "threadCpuMillisByName": {"bench-client": 0},
                "rssSamples": [
                    {"elapsedSeconds": 0, "rssBytes": 100},
                    {"elapsedSeconds": 30, "rssBytes": 150},
                ],
            },
            "cgroup": {
                "start": {"cpuStat": {"nr_periods": 0}},
                "stop": {"cpuStat": {"nr_periods": periods}},
                "throttledPeriodsDelta": throttled,
            },
        }
        return {"measurements": [row]}

    def soak(self, *, seconds=1800, third_counts=None, rss_delta=4):
        sample_count = int(seconds / 2 / 30) + 1
        rss_samples = [
            {"elapsedSeconds": seconds / 2 + 30 * index, "rssBytes": 1_000 + rss_delta * (index % 2)}
            for index in range(sample_count)
        ]
        rss_samples[-1]["elapsedSeconds"] = seconds
        report = self.step(10, seconds=seconds)
        row = report["measurements"][0]
        row.update(
            {
                "steadyStateSeconds": seconds,
                "successesByMeasurementThird": third_counts or [100, 99, 96],
            }
        )
        row["process"]["rssSamples"] = rss_samples
        report["git"] = {"dirty": False}
        return report

    def spike(self, plan, *, burst_rejected=40, recovery_after=20, baseline_ms=40, slow_ms=90):
        buckets = []
        total = plan.total_seconds()
        for start in range(0, total, 10):
            in_burst = plan.burst_start <= start < plan.burst_end
            recovering = plan.burst_end <= start < plan.burst_end + recovery_after
            p99_ms = slow_ms if in_burst or recovering else baseline_ms
            buckets.append(
                {
                    "startSeconds": start,
                    "offered": 100,
                    "rejected": burst_rejected // 6 if in_burst else 0,
                    "successes": 90,
                    "completed": 90,
                    "engineOverhead": {"p99Nanos": p99_ms * 1_000_000},
                }
            )
        report = self.step(plan.peak_rate)
        report["measurements"][0]["timeSeries"] = buckets
        return report

    def faults(self, *, admitted=100, once=100, missing=0, duplicated=0, served=300, restart=None):
        report = self.step(10)
        row = report["measurements"][0]
        row["faults"] = {"errorRatio": 0.05, "slowRatio": 0.05, "slowMillis": 2000}
        row["terminalAccounting"] = {
            "admitted": admitted,
            "terminalOnce": once,
            "missing": missing,
            "duplicated": duplicated,
        }
        row["externalCalls"] = {
            "servedRequests": served,
            "executionsAdmitted": admitted,
            "httpNodesPerExecution": 3,
            "declaredAttemptsPerCall": 1,
        }
        if restart is not None:
            row["restart"] = {"observed": restart}
        return report


REPORTS = ReportBuilder()


class StepEvaluatorTests(unittest.TestCase):
    def setUp(self):
        self.evaluator = STRESS.StepEvaluator()

    def test_accepts_a_healthy_step(self):
        # Arrange
        report = REPORTS.step(25)

        # Act
        summary = self.evaluator.evaluate(report)

        # Assert
        self.assertTrue(summary.passed, summary.reasons)
        self.assertAlmostEqual(summary.success_rate, 25.0)
        self.assertAlmostEqual(summary.cpu_seconds_per_success, 0.02)
        self.assertEqual(summary.rss_peak_bytes, 150)
        self.assertEqual(summary.overhead_p99_ms, 80)

    def test_rejects_each_breaking_condition(self):
        # Arrange
        cases = {
            "successes": REPORTS.step(25, success_ratio=0.94),
            "p99": REPORTS.step(25, p99_ms=200),
            "errors": REPORTS.step(25, errors=1),
            "rejections": REPORTS.step(25, rejected=30),
            "throttling": REPORTS.step(25, throttled=51),
            "generator": REPORTS.step(25, generator_limited=True),
        }

        # Act
        results = {name: self.evaluator.evaluate(report) for name, report in cases.items()}

        # Assert
        for name, summary in results.items():
            self.assertFalse(summary.passed, name)
            self.assertEqual(len(summary.reasons), 1, f"{name}: {summary.reasons}")

    def test_accepts_the_exact_limits(self):
        # Arrange
        report = REPORTS.step(25, success_ratio=0.95, p99_ms=199, rejected=29, throttled=50)

        # Act
        summary = self.evaluator.evaluate(report)

        # Assert
        self.assertTrue(summary.passed, summary.reasons)

    def test_missing_cgroup_counters_fail_the_step(self):
        # Arrange
        report = REPORTS.step(25)
        del report["measurements"][0]["cgroup"]["throttledPeriodsDelta"]

        # Act
        summary = self.evaluator.evaluate(report)

        # Assert
        self.assertFalse(summary.passed)
        self.assertIsNone(summary.throttled_ratio)

    def test_cpu_per_success_excludes_the_client_threads(self):
        # Arrange
        report = REPORTS.step(10, cpu_millis=40_000)
        report["measurements"][0]["process"]["threadCpuMillisByName"]["bench-client"] = 10_000

        # Act
        summary = self.evaluator.evaluate(report)

        # Assert
        self.assertAlmostEqual(summary.cpu_seconds_per_success, 30 / 1200)


class RampPlanTests(unittest.TestCase):
    def run_ramp(self, failing):
        plan = STRESS.RampPlan()
        evaluator = STRESS.StepEvaluator()
        executed = []
        while (rate := plan.next_rate(executed)) is not None:
            ratio = 0.5 if rate in failing else 1.0
            executed.append(evaluator.evaluate(REPORTS.step(rate, success_ratio=ratio)))
        return plan, executed

    def test_runs_every_step_when_none_breaks(self):
        # Arrange
        failing = set()

        # Act
        plan, executed = self.run_ramp(failing)

        # Assert
        self.assertEqual([step.rate for step in executed], list(STRESS.StressSettings.RAMP_STEPS))
        self.assertEqual(plan.maximum_sustainable(executed), 100)

    def test_stops_one_step_after_the_first_failure(self):
        # Arrange
        failing = {35, 50, 75, 100}

        # Act
        plan, executed = self.run_ramp(failing)

        # Assert
        self.assertEqual([step.rate for step in executed], [5, 10, 15, 20, 25, 35, 50])
        self.assertEqual(plan.maximum_sustainable(executed), 25)

    def test_reports_no_maximum_when_the_first_step_breaks(self):
        # Arrange
        failing = set(STRESS.StressSettings.RAMP_STEPS)

        # Act
        plan, executed = self.run_ramp(failing)

        # Assert
        self.assertEqual([step.rate for step in executed], [5, 10])
        self.assertIsNone(plan.maximum_sustainable(executed))

    def test_the_extra_step_may_pass_and_becomes_the_maximum(self):
        # Arrange
        failing = {35}

        # Act
        plan, executed = self.run_ramp(failing)

        # Assert
        self.assertEqual(executed[-1].rate, 50)
        self.assertEqual(plan.maximum_sustainable(executed), 50)


class SpikeTests(unittest.TestCase):
    def test_plan_uses_half_and_five_times_the_maximum(self):
        # Arrange
        maximum = 20

        # Act
        plan = STRESS.SpikePlan.from_maximum(maximum)

        # Assert
        self.assertEqual((plan.base_rate, plan.peak_rate), (10, 100))
        self.assertEqual(plan.schedule(), "120:10,60:100,300:10")
        self.assertEqual(plan.total_seconds(), 480)

    def test_plan_caps_the_peak_at_the_generator_limit(self):
        # Arrange
        maximum = 100

        # Act
        plan = STRESS.SpikePlan.from_maximum(maximum)

        # Assert
        self.assertEqual(plan.peak_rate, 256)
        self.assertEqual(plan.base_rate, 50)

    def test_recovery_is_measured_from_the_end_of_the_burst(self):
        # Arrange
        plan = STRESS.SpikePlan.from_maximum(20)
        report = REPORTS.spike(plan, recovery_after=30)

        # Act
        result = STRESS.SpikeEvaluator().evaluate(report, plan)

        # Assert
        self.assertEqual(result["recoverySeconds"], 30)
        self.assertTrue(result["recovered"])
        self.assertEqual(result["rejectedDuringBurst"], 36)
        self.assertAlmostEqual(result["baselineOverheadP99Ms"], 40)

    def test_never_recovering_reports_none(self):
        # Arrange
        plan = STRESS.SpikePlan.from_maximum(20)
        report = REPORTS.spike(plan, recovery_after=10_000)

        # Act
        result = STRESS.SpikeEvaluator().evaluate(report, plan)

        # Assert
        self.assertIsNone(result["recoverySeconds"])
        self.assertFalse(result["recovered"])

    def test_missing_pre_burst_buckets_are_invalid(self):
        # Arrange
        plan = STRESS.SpikePlan.from_maximum(20)
        report = REPORTS.spike(plan)
        report["measurements"][0]["timeSeries"] = []

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "pre-burst"):
            STRESS.SpikeEvaluator().evaluate(report, plan)


class SoakAndFaultTests(unittest.TestCase):
    def test_soak_passes_a_stable_report(self):
        # Arrange
        report = REPORTS.soak()

        # Act
        result = STRESS.SoakEvaluator().evaluate(report)

        # Assert
        self.assertTrue(result["passed"])

    def test_soak_fails_when_throughput_decays(self):
        # Arrange
        report = REPORTS.soak(third_counts=[100, 95, 90])

        # Act
        result = STRESS.SoakEvaluator().evaluate(report)

        # Assert
        self.assertFalse(result["passed"])

    def test_faults_pass_when_every_execution_ends_once(self):
        # Arrange
        report = REPORTS.faults()

        # Act
        result = STRESS.FaultEvaluator().evaluate(report, restart_expected=False)

        # Assert
        self.assertTrue(result["passed"], result["reasons"])

    def test_faults_fail_on_an_injected_duplicate_terminal(self):
        # Arrange
        report = REPORTS.faults(once=99, duplicated=1)

        # Act
        result = STRESS.FaultEvaluator().evaluate(report, restart_expected=False)

        # Assert
        self.assertFalse(result["passed"])
        self.assertIn("more than one terminal status", " ".join(result["reasons"]))

    def test_faults_fail_on_a_missing_terminal(self):
        # Arrange
        report = REPORTS.faults(once=99, missing=1)

        # Act
        result = STRESS.FaultEvaluator().evaluate(report, restart_expected=False)

        # Assert
        self.assertFalse(result["passed"])

    def test_faults_fail_when_external_calls_exceed_the_declared_attempts(self):
        # Arrange
        report = REPORTS.faults(served=301)

        # Act
        result = STRESS.FaultEvaluator().evaluate(report, restart_expected=False)

        # Assert
        self.assertFalse(result["passed"])
        self.assertIn("external calls", " ".join(result["reasons"]))

    def test_durable_faults_require_an_observed_restart(self):
        # Arrange
        missing = REPORTS.faults(restart=False)
        observed = REPORTS.faults(restart=True)

        # Act
        failed = STRESS.FaultEvaluator().evaluate(missing, restart_expected=True)
        passed = STRESS.FaultEvaluator().evaluate(observed, restart_expected=True)

        # Assert
        self.assertFalse(failed["passed"])
        self.assertTrue(passed["passed"], passed["reasons"])


class StepRunnerEnvironmentTests(unittest.TestCase):
    def test_environment_lifts_the_single_origin_provider_defaults(self) -> None:
        # Arrange
        runner = STRESS.StepRunner(Path("."), "image:tag", Path("."))
        request = STRESS.StepRequest(
            STRESS.ProfileDefinition("ramp", 120, "volatile"), 10, 120, 30, 20
        )

        # Act
        environment = runner.environment(request, Path("report.json"))

        # Assert
        self.assertEqual(environment["FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY"], "64")
        self.assertEqual(environment["FLEKTOR_BENCH_HTTP_DESTINATION_RPS"], "0")
        self.assertEqual(environment["FLEKTOR_BENCH_NODES"], "120")
        self.assertEqual(environment["FLEKTOR_BENCH_FEATURES"], "decision-workflow,alloc-jemalloc,postgres-state")
        self.assertEqual(environment["FLEKTOR_BENCH_CLIENT_THREADS"], "2")


class PostgresServiceTests(unittest.TestCase):
    def test_durable_steps_receive_the_service_address_and_volatile_steps_do_not(self) -> None:
        # Arrange
        runner = STRESS.StepRunner(Path("."), "image:tag", Path("."), STRESS.PostgresService())
        durable = STRESS.StepRequest(
            STRESS.ProfileDefinition("durable", 40, "postgres"), 10, 120, 30, 20
        )
        volatile = STRESS.StepRequest(
            STRESS.ProfileDefinition("ramp", 40, "volatile"), 10, 120, 30, 20
        )

        # Act
        durable_environment = runner.environment(durable, Path("a.json"))
        volatile_environment = runner.environment(volatile, Path("b.json"))

        # Assert
        self.assertIn("host.docker.internal:55433", durable_environment["FLEKTOR_BENCH_POSTGRES_URL"])
        self.assertEqual(durable_environment["FLEKTOR_BENCH_STORE"], "postgres")
        self.assertNotIn("FLEKTOR_BENCH_POSTGRES_URL", volatile_environment)

    def test_reset_drops_and_recreates_the_public_schema(self) -> None:
        # Arrange
        calls = []

        def record(command, **options):
            calls.append(command)
            return types.SimpleNamespace(returncode=0)

        service = STRESS.PostgresService(run=record)

        # Act
        service.reset()

        # Assert
        self.assertEqual(calls[0][:5], ["docker", "exec", "flektor-stress-pg", "psql", "-U"])
        self.assertIn("drop schema public cascade; create schema public", calls[0])


class DiskGuardTests(unittest.TestCase):
    def test_stops_below_the_free_space_floor(self):
        # Arrange
        guard = STRESS.DiskGuard(50, usage=lambda path: Disk(0, 0, 49 * 1024**3))

        # Act / Assert
        with self.assertRaisesRegex(RuntimeError, "49.0 GiB free"):
            guard.check()

    def test_allows_the_floor_exactly(self):
        # Arrange
        guard = STRESS.DiskGuard(50, usage=lambda path: Disk(0, 0, 50 * 1024**3))

        # Act / Assert
        guard.check()


class FakeRunner:
    def __init__(self, capacity, fail_faults=False):
        self.capacity = capacity
        self.fail_faults = fail_faults
        self.requests = []

    def run(self, request, output):
        self.requests.append(request)
        if request.schedule:
            plan = STRESS.SpikePlan.from_maximum(self.capacity)
            report = REPORTS.spike(plan)
        elif request.faults:
            report = REPORTS.faults(
                once=99 if self.fail_faults else 100,
                duplicated=1 if self.fail_faults else 0,
                restart=True if request.restart_at else None,
            )
        elif request.seconds == STRESS.StressSettings.SOAK_SECONDS:
            report = REPORTS.soak()
        else:
            ratio = 1.0 if request.rate <= self.capacity else 0.5
            report = REPORTS.step(request.rate, success_ratio=ratio, cpu_millis=request.rate * 2000)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report))
        return report


class CampaignTests(unittest.TestCase):
    def campaign(self, directory, runner, rates=None):
        return STRESS.Campaign(
            runner,
            STRESS.ReportStore(Path(directory)),
            STRESS.DiskGuard(1, usage=lambda path: Disk(0, 0, 10**12)),
            rates or STRESS.RateSource(),
        )

    def test_ramp_stops_after_the_breaking_step_and_records_report_hashes(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=25)
            campaign = self.campaign(directory, runner)
            profile = STRESS.ProfileDefinition("ramp", 40, "volatile")

            # Act
            result = campaign.run_round(1, [profile])["ramp-n40"]

            # Assert
            self.assertEqual([request.rate for request in runner.requests], [5, 10, 15, 20, 25, 35, 50])
            self.assertEqual(result["maximumSustainableRate"], 25)
            self.assertEqual(len(result["reports"][0]["sha256"]), 64)
            self.assertEqual(runner.requests[0].seconds, 120)
            self.assertEqual(runner.requests[0].warmup, 30)
            self.assertEqual(runner.requests[0].clients, 16)

    def test_soak_spike_and_faults_derive_their_rates_from_the_ramp(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=20)
            campaign = self.campaign(directory, runner)
            profiles = STRESS.ProfileCatalog.definitions(
                ["ramp", "soak", "spike", "faults"], [40]
            )

            # Act
            result = campaign.run_round(1, profiles)

            # Assert
            soak, spike, faults = (
                result["soak-n40"],
                result["spike-n40"],
                result["faults-n40"],
            )
            self.assertEqual(soak["rate"], 14)
            self.assertTrue(soak["passed"])
            self.assertEqual(spike["plan"]["schedule"], "120:10,60:100,300:10")
            self.assertEqual(faults["rate"], 14)
            self.assertTrue(faults["passed"])
            fault_request = [r for r in runner.requests if r.faults][0]
            self.assertIsNone(fault_request.restart_at)

    def test_durable_faults_restart_in_the_middle_of_the_run(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=10)
            campaign = self.campaign(directory, runner)
            profiles = STRESS.ProfileCatalog.definitions(["durable", "faults-durable"], [120])

            # Act
            result = campaign.run_round(1, profiles)

            # Assert
            fault_request = [r for r in runner.requests if r.faults][0]
            self.assertEqual(fault_request.restart_at, 300)
            self.assertEqual(fault_request.profile.store, "postgres")
            self.assertTrue(result["faults-durable-n120"]["passed"])

    def test_a_dependent_profile_without_a_ramp_rate_is_an_error(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            campaign = self.campaign(directory, FakeRunner(capacity=10))
            profiles = STRESS.ProfileCatalog.definitions(["soak"], [40])

            # Act / Assert
            with self.assertRaisesRegex(RuntimeError, "needs a sustainable rate"):
                campaign.run_round(1, profiles)

    def test_a_low_disk_stops_before_the_next_profile(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=10)
            campaign = STRESS.Campaign(
                runner,
                STRESS.ReportStore(Path(directory)),
                STRESS.DiskGuard(50, usage=lambda path: Disk(0, 0, 10 * 1024**3)),
                STRESS.RateSource(),
            )
            profiles = STRESS.ProfileCatalog.definitions(["ramp"], [40])

            # Act / Assert
            with self.assertRaisesRegex(RuntimeError, "GiB free"):
                campaign.run_round(1, profiles)
            self.assertEqual(runner.requests, [])

    def test_rates_from_a_baseline_summary_use_the_lowest_round(self):
        # Arrange
        summary = {
            "profiles": {
                "ramp-n40": {
                    "definition": {"name": "ramp"},
                    "rounds": [{"maximumSustainableRate": 25}, {"maximumSustainableRate": 20}],
                },
                "soak-n40": {"definition": {"name": "soak"}, "rounds": [{}]},
            }
        }

        # Act
        rates = STRESS.RateSource.from_summary(summary)

        # Assert
        self.assertEqual(rates.maximum("ramp-n40"), 20)
        self.assertIsNone(rates.maximum("soak-n40"))


class ComparisonTests(unittest.TestCase):
    def ramp_profile(self, maximums, cpu):
        rounds = []
        for maximum, cost in zip(maximums, cpu):
            steps = [
                {
                    "rate": rate,
                    "passed": rate <= maximum,
                    "cpu_seconds_per_success": cost,
                }
                for rate in (5, 10, 15, 20, 25, 35, 50)
            ]
            rounds.append({"steps": steps, "maximumSustainableRate": maximum})
        return {"definition": {"name": "ramp"}, "rounds": rounds}

    def summary(self, **profiles):
        return {"profiles": profiles}

    def test_identical_summaries_have_no_findings(self):
        # Arrange
        baseline = self.summary(**{"ramp-n40": self.ramp_profile([25, 25], [0.10, 0.11])})

        # Act
        findings = STRESS.SummaryComparer().compare(baseline, copy.deepcopy(baseline))

        # Assert
        self.assertEqual(findings, [])

    def test_flags_a_maximum_more_than_one_step_lower(self):
        # Arrange
        baseline = self.summary(**{"ramp-n40": self.ramp_profile([35, 35], [0.10, 0.10])})
        one_step = self.summary(**{"ramp-n40": self.ramp_profile([25, 25], [0.10, 0.10])})
        two_steps = self.summary(**{"ramp-n40": self.ramp_profile([20, 20], [0.10, 0.10])})

        # Act
        within = STRESS.SummaryComparer().compare(baseline, one_step)
        beyond = STRESS.SummaryComparer().compare(baseline, two_steps)

        # Assert
        self.assertEqual(within, [])
        self.assertEqual([finding.kind for finding in beyond], ["maximum-sustainable-rate"])

    def test_flags_cpu_above_the_baseline_spread(self):
        # Arrange
        baseline = self.summary(**{"ramp-n40": self.ramp_profile([25, 25], [0.100, 0.110])})
        within = self.summary(**{"ramp-n40": self.ramp_profile([25, 25], [0.115, 0.115])})
        above = self.summary(**{"ramp-n40": self.ramp_profile([25, 25], [0.120, 0.120])})

        # Act
        inside = STRESS.SummaryComparer().compare(baseline, within)
        outside = STRESS.SummaryComparer().compare(baseline, above)

        # Assert
        self.assertEqual(inside, [])
        self.assertEqual([finding.kind for finding in outside], ["cpu-per-success"])

    def test_flags_a_soak_failure(self):
        # Arrange
        baseline = self.summary(**{"soak-n40": {"definition": {"name": "soak"}, "rounds": [{"passed": True}]}})
        candidate = self.summary(**{"soak-n40": {"definition": {"name": "soak"}, "rounds": [{"passed": False}]}})

        # Act
        findings = STRESS.SummaryComparer().compare(baseline, candidate)

        # Assert
        self.assertEqual([finding.kind for finding in findings], ["soak-failure"])

    def test_flags_a_fault_correctness_failure(self):
        # Arrange
        passing = {"passed": True, "evaluation": {"reasons": []}}
        failing = {"passed": False, "evaluation": {"reasons": ["duplicate terminal"]}}
        baseline = self.summary(**{"faults-n40": {"definition": {"name": "faults"}, "rounds": [passing]}})
        candidate = self.summary(**{"faults-n40": {"definition": {"name": "faults"}, "rounds": [failing]}})

        # Act
        findings = STRESS.SummaryComparer().compare(baseline, candidate)

        # Assert
        self.assertEqual([finding.kind for finding in findings], ["fault-correctness"])
        self.assertIn("duplicate terminal", findings[0].detail)

    def test_flags_a_longer_spike_recovery(self):
        # Arrange
        def spike(*recoveries):
            return {
                "definition": {"name": "spike"},
                "rounds": [{"evaluation": {"recoverySeconds": value}} for value in recoveries],
            }

        baseline = self.summary(**{"spike-n40": spike(20, 30)})

        # Act
        same = STRESS.SummaryComparer().compare(baseline, self.summary(**{"spike-n40": spike(30, 20)}))
        longer = STRESS.SummaryComparer().compare(baseline, self.summary(**{"spike-n40": spike(40, 20)}))
        never = STRESS.SummaryComparer().compare(baseline, self.summary(**{"spike-n40": spike(None, 20)}))

        # Assert
        self.assertEqual(same, [])
        self.assertEqual([finding.kind for finding in longer], ["spike-recovery"])
        self.assertEqual([finding.kind for finding in never], ["spike-recovery"])

    def test_ignores_profiles_the_candidate_did_not_run(self):
        # Arrange
        baseline = self.summary(**{"ramp-n40": self.ramp_profile([25], [0.1])})
        candidate = self.summary()

        # Act
        findings = STRESS.SummaryComparer().compare(baseline, candidate)

        # Assert
        self.assertEqual(findings, [])

    def test_comparing_a_recorded_campaign_against_itself_is_clean(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=20)
            campaign = STRESS.Campaign(
                runner,
                STRESS.ReportStore(Path(directory)),
                STRESS.DiskGuard(1, usage=lambda path: Disk(0, 0, 10**12)),
                STRESS.RateSource(),
            )
            profiles = STRESS.ProfileCatalog.definitions(["ramp", "soak", "spike", "faults"], [40])
            rounds = [campaign.run_round(1, profiles), campaign.run_round(2, profiles)]
            summary = STRESS.SummaryWriter({"revision": "abc"}).build(profiles, rounds)

            # Act
            findings = STRESS.SummaryComparer().compare(summary, copy.deepcopy(summary))

            # Assert
            self.assertEqual(findings, [])


class SummaryWriterTests(unittest.TestCase):
    def test_markdown_lists_each_step_and_the_maximum(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            runner = FakeRunner(capacity=10)
            campaign = STRESS.Campaign(
                runner,
                STRESS.ReportStore(Path(directory)),
                STRESS.DiskGuard(1, usage=lambda path: Disk(0, 0, 10**12)),
                STRESS.RateSource(),
            )
            profiles = STRESS.ProfileCatalog.definitions(["ramp", "soak"], [40])
            rounds = [campaign.run_round(1, profiles)]
            writer = STRESS.SummaryWriter({"revision": "abc", "imageDigest": "sha256:1"})

            # Act
            summary = writer.build(profiles, rounds)
            markdown = writer.markdown(summary)

            # Assert
            self.assertEqual(json.loads(json.dumps(summary)), summary)
            self.assertIn("## ramp-n40", markdown)
            self.assertIn("Maximum sustainable rate: 10/s", markdown)
            self.assertIn("- imageDigest: sha256:1", markdown)
            self.assertIn("## soak-n40", markdown)

    def test_unknown_profiles_are_rejected(self):
        # Arrange
        names = ["ramp", "unknown"]

        # Act / Assert
        with self.assertRaisesRegex(ValueError, "unknown"):
            STRESS.ProfileCatalog.definitions(names, [40])


if __name__ == "__main__":
    unittest.main()
