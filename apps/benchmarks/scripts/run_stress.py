#!/usr/bin/env python3
"""Run, summarize and compare the PERF-21 stress profiles.

The driver runs the PERF-10 container through run-perf10-container.sh. It is a local suite and
never part of CI or of the full check. Step selection, the breaking-point rule, the profile
evaluators and the comparison mode work on recorded reports, so they run without a container.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

SCRIPT_DIRECTORY = Path(__file__).resolve().parent


def load_sustained_checker() -> Any:
    spec = importlib.util.spec_from_file_location(
        "check_sustained", SCRIPT_DIRECTORY / "check-sustained.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class StressSettings:
    RAMP_STEPS = (5, 10, 15, 20, 25, 35, 50, 75, 100)
    NODE_COUNTS = (40, 120)
    RESPONSE_BYTES = 10 * 1024
    VCPUS = 4
    WARMUP_SECONDS = 30
    STEP_SECONDS = 120
    SOAK_SECONDS = 1800
    SOAK_FRACTION = 0.7
    FAULT_SECONDS = 600
    SPIKE_BASE_FRACTION = 0.5
    SPIKE_PEAK_FACTOR = 5
    SPIKE_BEFORE_SECONDS = 120
    SPIKE_BURST_SECONDS = 60
    SPIKE_AFTER_SECONDS = 300
    SPIKE_RECOVERY_TOLERANCE = 0.10
    MAX_RATE = 256
    MAX_CLIENTS = 512
    MIN_FREE_GIB = 50
    SUCCESS_RATIO = 0.95
    OVERHEAD_P99_LIMIT_NANOS = 200_000_000
    REJECTION_LIMIT = 0.01
    THROTTLE_LIMIT = 0.05
    FAULT_ERROR_RATIO = "0.05"
    FAULT_SLOW_RATIO = "0.05"
    FAULT_SLOW_MS = "2000"
    FEATURES = "decision-workflow,alloc-jemalloc,postgres-state"
    CLIENT_THREADS = "2"
    DESTINATION_CONCURRENCY = "64"
    DESTINATION_RPS = "0"
    BUCKET_SECONDS = 10


@dataclass(frozen=True)
class ProfileDefinition:
    name: str
    nodes: int
    store: str

    @property
    def key(self) -> str:
        return f"{self.name}-n{self.nodes}"

    @property
    def kind(self) -> str:
        return self.name.split("-")[0]

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "nodes": self.nodes, "store": self.store, "key": self.key}


class ProfileCatalog:
    VOLATILE = ("ramp", "soak", "spike", "faults")
    DURABLE = ("durable", "faults-durable")

    @classmethod
    def names(cls) -> tuple[str, ...]:
        return cls.VOLATILE + cls.DURABLE

    @classmethod
    def definitions(cls, names: list[str], node_counts: list[int]) -> list[ProfileDefinition]:
        unknown = [name for name in names if name not in cls.names()]
        if unknown:
            raise ValueError(f"unknown profiles: {', '.join(unknown)}")
        ordered = [name for name in cls.names() if name in names]
        return [
            ProfileDefinition(name, nodes, "postgres" if name in cls.DURABLE else "volatile")
            for nodes in node_counts
            for name in ordered
        ]


@dataclass
class StepSummary:
    rate: int
    passed: bool
    reasons: list[str]
    offered_rate: float
    success_rate: float
    overhead_p50_ms: Optional[float]
    overhead_p95_ms: Optional[float]
    overhead_p99_ms: Optional[float]
    cpu_seconds_per_success: Optional[float]
    rss_peak_bytes: Optional[int]
    throttled_periods: Optional[int]
    throttled_ratio: Optional[float]
    errors: int
    rejections: int
    report_sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


class StepEvaluator:
    def evaluate(self, report: dict[str, Any]) -> StepSummary:
        row = report["measurements"][0]
        rate = int(row["targetRateCallsPerSecond"])
        wall = float(row["measurementWallSeconds"])
        successes = int(row["successCount"])
        success_rate = successes / wall if wall > 0 else 0.0
        offered_requests = int(row["offeredRequests"])
        rejections = int(row["rejectedRequests"])
        errors = int(row["errorCount"])
        overhead = row.get("successfulEngineOverhead") or {}
        p99 = overhead.get("p99Nanos")
        throttled, throttled_ratio = self.throttle(row)
        reasons: list[str] = []
        if success_rate < StressSettings.SUCCESS_RATIO * rate:
            reasons.append("successes per second below 95% of the offered rate")
        if p99 is None or p99 >= StressSettings.OVERHEAD_P99_LIMIT_NANOS:
            reasons.append("successful engine overhead p99 is not below 200 ms")
        if errors > 0:
            reasons.append("Host errors")
        if offered_requests <= 0 or rejections / offered_requests >= StressSettings.REJECTION_LIMIT:
            reasons.append("client rejections at or above 1%")
        if row.get("generatorRateLimited"):
            reasons.append("the generator did not offer the target rate")
        if throttled_ratio is None:
            reasons.append("cgroup throttling counters are unavailable")
        elif throttled_ratio > StressSettings.THROTTLE_LIMIT:
            reasons.append("CPU throttled for more than 5% of periods")
        return StepSummary(
            rate=rate,
            passed=not reasons,
            reasons=reasons,
            offered_rate=float(row.get("offeredRateCallsPerSecond", 0.0)),
            success_rate=success_rate,
            overhead_p50_ms=self.milliseconds(overhead.get("p50Nanos")),
            overhead_p95_ms=self.milliseconds(overhead.get("p95Nanos")),
            overhead_p99_ms=self.milliseconds(p99),
            cpu_seconds_per_success=self.cpu_per_success(row, successes),
            rss_peak_bytes=self.rss_peak(row),
            throttled_periods=throttled,
            throttled_ratio=throttled_ratio,
            errors=errors,
            rejections=rejections,
        )

    @staticmethod
    def milliseconds(nanos: Optional[int]) -> Optional[float]:
        return None if nanos is None else nanos / 1_000_000

    @staticmethod
    def throttle(row: dict[str, Any]) -> tuple[Optional[int], Optional[float]]:
        cgroup = row.get("cgroup") or {}
        throttled = cgroup.get("throttledPeriodsDelta")
        start = ((cgroup.get("start") or {}).get("cpuStat") or {}).get("nr_periods")
        stop = ((cgroup.get("stop") or {}).get("cpuStat") or {}).get("nr_periods")
        if throttled is None or start is None or stop is None or stop <= start:
            return throttled, None
        return throttled, throttled / (stop - start)

    @staticmethod
    def cpu_per_success(row: dict[str, Any], successes: int) -> Optional[float]:
        process = row.get("process") or {}
        cpu_millis = process.get("cpuMillis")
        if cpu_millis is None or successes <= 0:
            return None
        client = (process.get("threadCpuMillisByName") or {}).get("bench-client", 0)
        return max(0, cpu_millis - client) / 1000 / successes

    @staticmethod
    def rss_peak(row: dict[str, Any]) -> Optional[int]:
        samples = (row.get("process") or {}).get("rssSamples") or []
        values = [int(sample["rssBytes"]) for sample in samples]
        return max(values) if values else None


class RampPlan:
    def next_rate(self, executed: list[StepSummary]) -> Optional[int]:
        steps = StressSettings.RAMP_STEPS
        if len(executed) >= len(steps):
            return None
        first_failure = next((index for index, step in enumerate(executed) if not step.passed), None)
        if first_failure is not None and len(executed) > first_failure + 1:
            return None
        return steps[len(executed)]

    def maximum_sustainable(self, executed: list[StepSummary]) -> Optional[int]:
        passed = [step.rate for step in executed if step.passed]
        return max(passed) if passed else None


@dataclass(frozen=True)
class SpikePlan:
    base_rate: int
    peak_rate: int

    @classmethod
    def from_maximum(cls, maximum: int) -> "SpikePlan":
        base = max(1, round(maximum * StressSettings.SPIKE_BASE_FRACTION))
        peak = min(maximum * StressSettings.SPIKE_PEAK_FACTOR, StressSettings.MAX_RATE)
        return cls(base_rate=base, peak_rate=max(peak, base))

    @property
    def burst_start(self) -> int:
        return StressSettings.SPIKE_BEFORE_SECONDS

    @property
    def burst_end(self) -> int:
        return self.burst_start + StressSettings.SPIKE_BURST_SECONDS

    def schedule(self) -> str:
        return (
            f"{StressSettings.SPIKE_BEFORE_SECONDS}:{self.base_rate},"
            f"{StressSettings.SPIKE_BURST_SECONDS}:{self.peak_rate},"
            f"{StressSettings.SPIKE_AFTER_SECONDS}:{self.base_rate}"
        )

    def total_seconds(self) -> int:
        return (
            StressSettings.SPIKE_BEFORE_SECONDS
            + StressSettings.SPIKE_BURST_SECONDS
            + StressSettings.SPIKE_AFTER_SECONDS
        )

    def to_dict(self) -> dict[str, Any]:
        return {"baseRate": self.base_rate, "peakRate": self.peak_rate, "schedule": self.schedule()}


class SpikeEvaluator:
    SETTLE_SECONDS = 30

    def evaluate(self, report: dict[str, Any], plan: SpikePlan) -> dict[str, Any]:
        row = report["measurements"][0]
        buckets = row.get("timeSeries") or []
        width = StressSettings.BUCKET_SECONDS
        before = [
            self.p99(bucket)
            for bucket in buckets
            if self.SETTLE_SECONDS <= bucket["startSeconds"] < plan.burst_start
            and self.p99(bucket) is not None
        ]
        if not before:
            raise ValueError("the spike report has no pre-burst latency buckets")
        baseline = sum(before) / len(before)
        limit = baseline * (1 + StressSettings.SPIKE_RECOVERY_TOLERANCE)
        after = [bucket for bucket in buckets if bucket["startSeconds"] >= plan.burst_end]
        recovery = None
        for index, bucket in enumerate(after):
            value = self.p99(bucket)
            following = self.p99(after[index + 1]) if index + 1 < len(after) else None
            if value is not None and value <= limit and (following is None or following <= limit):
                recovery = bucket["startSeconds"] - plan.burst_end
                break
        rejected = sum(
            bucket["rejected"]
            for bucket in buckets
            if plan.burst_start <= bucket["startSeconds"] < plan.burst_end
        )
        offered = sum(
            bucket["offered"]
            for bucket in buckets
            if plan.burst_start <= bucket["startSeconds"] < plan.burst_end
        )
        return {
            "baselineOverheadP99Ms": baseline / 1_000_000,
            "recoveryLimitMs": limit / 1_000_000,
            "recoverySeconds": recovery,
            "recovered": recovery is not None,
            "rejectedDuringBurst": rejected,
            "offeredDuringBurst": offered,
            "bucketSeconds": width,
            "errors": int(row["errorCount"]),
        }

    @staticmethod
    def p99(bucket: dict[str, Any]) -> Optional[int]:
        overhead = bucket.get("engineOverhead")
        return None if not overhead else overhead.get("p99Nanos")


class SoakEvaluator:
    def __init__(self, checker: Any = None) -> None:
        self.checker = checker or load_sustained_checker()

    def evaluate(self, report: dict[str, Any]) -> dict[str, Any]:
        result = self.checker.evaluate(report)
        result["passed"] = bool(
            result["rssPlateau"]
            and result["throughputStable"]
            and not result["generatorRateLimited"]
        )
        return result


class FaultEvaluator:
    def evaluate(self, report: dict[str, Any], restart_expected: bool) -> dict[str, Any]:
        row = report["measurements"][0]
        accounting = row.get("terminalAccounting")
        calls = row.get("externalCalls")
        reasons: list[str] = []
        if not row.get("faults"):
            reasons.append("the fault server ratios were not enabled")
        if accounting is None:
            reasons.append("terminal accounting is missing")
        else:
            if accounting["duplicated"] > 0:
                reasons.append("an execution reached more than one terminal status")
            if accounting["missing"] > 0:
                reasons.append("an admitted execution never reached a terminal status")
            if accounting["terminalOnce"] != accounting["admitted"]:
                reasons.append("not every admitted execution has exactly one terminal status")
        if calls is None:
            reasons.append("external call accounting is missing")
        elif accounting is not None:
            allowed = (
                calls["executionsAdmitted"]
                * calls["httpNodesPerExecution"]
                * calls["declaredAttemptsPerCall"]
            )
            if calls["servedRequests"] > allowed:
                reasons.append("external calls exceed the declared attempts per call")
        if restart_expected:
            restart = row.get("restart") or {}
            if not restart.get("observed"):
                reasons.append("the Host restart was not observed")
        return {
            "passed": not reasons,
            "reasons": reasons,
            "terminalAccounting": accounting,
            "externalCalls": calls,
            "successCount": row.get("successCount"),
            "errorsByCode": row.get("errorsByCode"),
        }


@dataclass
class StepRequest:
    profile: ProfileDefinition
    rate: int
    seconds: int
    warmup: int
    clients: int
    schedule: Optional[str] = None
    faults: bool = False
    restart_at: Optional[int] = None
    label: str = ""


class PostgresService:
    """A throwaway PostgreSQL container the durable profiles share, reset before every step."""

    IMAGE = "postgres:16"
    NAME = "flektor-stress-pg"
    PORT = 55433

    def __init__(self, run: Callable[..., Any] = subprocess.run) -> None:
        self.run = run

    @property
    def url(self) -> str:
        return (
            f"postgres://postgres:postgres@host.docker.internal:{self.PORT}/postgres?sslmode=disable"
        )

    def start(self) -> None:
        self.run(["docker", "rm", "-f", self.NAME], capture_output=True, check=False)
        self.run(
            [
                "docker", "run", "-d", "--name", self.NAME,
                "-e", "POSTGRES_PASSWORD=postgres",
                "-p", f"127.0.0.1:{self.PORT}:5432", self.IMAGE,
            ],
            capture_output=True,
            check=True,
        )
        for _ in range(60):
            ready = self.run(
                ["docker", "exec", self.NAME, "pg_isready", "-U", "postgres"],
                capture_output=True,
                check=False,
            )
            if ready.returncode == 0:
                return
            time.sleep(1)
        raise RuntimeError("the stress PostgreSQL container did not become ready")

    def reset(self) -> None:
        self.run(
            [
                "docker", "exec", self.NAME, "psql", "-U", "postgres", "-qc",
                "drop schema public cascade; create schema public",
            ],
            capture_output=True,
            check=True,
        )

    def stop(self) -> None:
        self.run(["docker", "rm", "-f", self.NAME], capture_output=True, check=False)


class StepRunner:
    def __init__(
        self,
        repo_root: Path,
        image_tag: str,
        output_directory: Path,
        database: Optional[PostgresService] = None,
    ) -> None:
        self.repo_root = repo_root
        self.image_tag = image_tag
        self.output_directory = output_directory
        self.database = database

    def environment(self, request: StepRequest, output: Path) -> dict[str, str]:
        environment = dict(os.environ)
        environment.update(
            {
                "FLEKTOR_BENCH_LANE": "decision_load",
                "FLEKTOR_BENCH_NODES": str(request.profile.nodes),
                "FLEKTOR_BENCH_RESPONSE_BYTES": str(StressSettings.RESPONSE_BYTES),
                "FLEKTOR_BENCH_VCPUS": str(StressSettings.VCPUS),
                "FLEKTOR_BENCH_RATE": str(request.rate),
                "FLEKTOR_BENCH_CLIENTS": str(request.clients),
                "FLEKTOR_BENCH_WARMUP": str(request.warmup),
                "FLEKTOR_BENCH_SECONDS": str(request.seconds),
                "FLEKTOR_BENCH_OUTPUT": str(output),
                "FLEKTOR_BENCH_IMAGE_TAG": self.image_tag,
                "FLEKTOR_BENCH_SKIP_BUILD": "1",
                "FLEKTOR_BENCH_STORE": request.profile.store,
                "FLEKTOR_BENCH_FEATURES": StressSettings.FEATURES,
                "FLEKTOR_BENCH_CLIENT_THREADS": StressSettings.CLIENT_THREADS,
                "FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY": StressSettings.DESTINATION_CONCURRENCY,
                "FLEKTOR_BENCH_HTTP_DESTINATION_RPS": StressSettings.DESTINATION_RPS,
            }
        )
        if request.schedule:
            environment["FLEKTOR_BENCH_RATE_SCHEDULE"] = request.schedule
        if request.faults:
            environment["FLEKTOR_BENCH_FAULT_ERROR_RATIO"] = StressSettings.FAULT_ERROR_RATIO
            environment["FLEKTOR_BENCH_FAULT_SLOW_RATIO"] = StressSettings.FAULT_SLOW_RATIO
            environment["FLEKTOR_BENCH_FAULT_SLOW_MS"] = StressSettings.FAULT_SLOW_MS
        if request.restart_at is not None:
            environment["FLEKTOR_BENCH_RESTART_AT_SECONDS"] = str(request.restart_at)
        if request.profile.store == "postgres" and self.database is not None:
            environment["FLEKTOR_BENCH_POSTGRES_URL"] = self.database.url
        return environment

    def build_image(self) -> None:
        environment = dict(os.environ)
        environment["FLEKTOR_BENCH_IMAGE_TAG"] = self.image_tag
        environment["FLEKTOR_BENCH_BUILD_ONLY"] = "1"
        environment["FLEKTOR_BENCH_VCPUS"] = str(StressSettings.VCPUS)
        environment["FLEKTOR_BENCH_FEATURES"] = StressSettings.FEATURES
        subprocess.run(
            ["bash", str(SCRIPT_DIRECTORY / "run-perf10-container.sh")],
            check=True,
            cwd=self.repo_root,
            env=environment,
        )

    def run(self, request: StepRequest, output: Path) -> dict[str, Any]:
        output.parent.mkdir(parents=True, exist_ok=True)
        if request.profile.store == "postgres" and self.database is not None:
            self.database.reset()
        subprocess.run(
            ["bash", str(SCRIPT_DIRECTORY / "run-perf10-container.sh")],
            check=True,
            cwd=self.repo_root,
            env=self.environment(request, output),
        )
        return json.loads(output.read_text(encoding="utf-8"))


class DiskGuard:
    def __init__(
        self,
        minimum_gib: int = StressSettings.MIN_FREE_GIB,
        usage: Callable[[str], Any] = shutil.disk_usage,
        path: str = "/",
    ) -> None:
        self.minimum_bytes = minimum_gib * 1024**3
        self.usage = usage
        self.path = path

    def check(self) -> None:
        free = self.usage(self.path).free
        if free < self.minimum_bytes:
            raise RuntimeError(
                f"only {free / 1024**3:.1f} GiB free; the stress suite needs "
                f"{self.minimum_bytes / 1024**3:.0f} GiB"
            )


class ReportStore:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def path(self, round_index: int, profile: ProfileDefinition, label: str) -> Path:
        return self.directory / f"round-{round_index}" / f"{profile.key}-{label}.json"

    @staticmethod
    def digest(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()


class RateSource:
    def __init__(self, maximums: Optional[dict[str, int]] = None) -> None:
        self.maximums = dict(maximums or {})

    @classmethod
    def from_summary(cls, summary: dict[str, Any]) -> "RateSource":
        maximums: dict[str, int] = {}
        for key, profile in summary["profiles"].items():
            rounds = [
                item["maximumSustainableRate"]
                for item in profile["rounds"]
                if item.get("maximumSustainableRate") is not None
            ]
            if rounds and profile["definition"]["name"] in ("ramp", "durable"):
                maximums[key] = min(rounds)
        return cls(maximums)

    def maximum(self, key: str) -> Optional[int]:
        return self.maximums.get(key)

    def record(self, key: str, maximum: Optional[int]) -> None:
        if maximum is not None and key not in self.maximums:
            self.maximums[key] = maximum


class Campaign:
    def __init__(
        self,
        runner: Any,
        store: ReportStore,
        disk: DiskGuard,
        rates: RateSource,
        evaluator: Optional[StepEvaluator] = None,
        ramp: Optional[RampPlan] = None,
    ) -> None:
        self.runner = runner
        self.store = store
        self.disk = disk
        self.rates = rates
        self.evaluator = evaluator or StepEvaluator()
        self.ramp = ramp or RampPlan()
        self.soak = SoakEvaluator()
        self.spike = SpikeEvaluator()
        self.faults = FaultEvaluator()

    def clients(self, rate: int) -> int:
        return min(max(rate * 2, rate, 16), StressSettings.MAX_CLIENTS)

    def run_round(
        self, round_index: int, profiles: list[ProfileDefinition]
    ) -> dict[str, dict[str, Any]]:
        results: dict[str, dict[str, Any]] = {}
        for profile in profiles:
            self.disk.check()
            handler = getattr(self, f"run_{profile.kind}")
            results[profile.key] = handler(round_index, profile)
        return results

    def run_ramp_like(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        steps: list[StepSummary] = []
        reports: list[dict[str, str]] = []
        while (rate := self.ramp.next_rate(steps)) is not None:
            self.disk.check()
            request = StepRequest(
                profile=profile,
                rate=rate,
                seconds=StressSettings.STEP_SECONDS,
                warmup=StressSettings.WARMUP_SECONDS,
                clients=self.clients(rate),
                label=f"rate{rate}",
            )
            output = self.store.path(round_index, profile, request.label)
            report = self.runner.run(request, output)
            summary = self.evaluator.evaluate(report)
            summary.report_sha256 = self.store.digest(output)
            steps.append(summary)
            reports.append({"path": str(output), "sha256": summary.report_sha256})
        maximum = self.ramp.maximum_sustainable(steps)
        self.rates.record(profile.key, maximum)
        return {
            "steps": [step.to_dict() for step in steps],
            "maximumSustainableRate": maximum,
            "reports": reports,
        }

    def run_ramp(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        return self.run_ramp_like(round_index, profile)

    def run_durable(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        return self.run_ramp_like(round_index, profile)

    def reference_maximum(self, profile: ProfileDefinition) -> int:
        ramp_name = "durable" if profile.store == "postgres" else "ramp"
        key = ProfileDefinition(ramp_name, profile.nodes, profile.store).key
        maximum = self.rates.maximum(key)
        if maximum is None:
            raise RuntimeError(f"{profile.key} needs a sustainable rate from {key}")
        return maximum

    def run_soak(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        rate = max(1, int(self.reference_maximum(profile) * StressSettings.SOAK_FRACTION))
        request = StepRequest(
            profile=profile,
            rate=rate,
            seconds=StressSettings.SOAK_SECONDS,
            warmup=StressSettings.WARMUP_SECONDS,
            clients=self.clients(rate),
            label=f"rate{rate}",
        )
        output = self.store.path(round_index, profile, request.label)
        report = self.runner.run(request, output)
        evaluation = self.soak.evaluate(report)
        step = self.evaluator.evaluate(report)
        return {
            "rate": rate,
            "passed": evaluation["passed"],
            "evaluation": evaluation,
            "step": step.to_dict(),
            "reports": [{"path": str(output), "sha256": self.store.digest(output)}],
        }

    def run_spike(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        plan = SpikePlan.from_maximum(self.reference_maximum(profile))
        request = StepRequest(
            profile=profile,
            rate=plan.peak_rate,
            seconds=plan.total_seconds(),
            warmup=StressSettings.WARMUP_SECONDS,
            clients=self.clients(plan.peak_rate),
            schedule=plan.schedule(),
            label=f"base{plan.base_rate}-peak{plan.peak_rate}",
        )
        output = self.store.path(round_index, profile, request.label)
        report = self.runner.run(request, output)
        evaluation = self.spike.evaluate(report, plan)
        return {
            "plan": plan.to_dict(),
            "evaluation": evaluation,
            "reports": [{"path": str(output), "sha256": self.store.digest(output)}],
        }

    def run_faults(self, round_index: int, profile: ProfileDefinition) -> dict[str, Any]:
        durable = profile.store == "postgres"
        rate = max(1, int(self.reference_maximum(profile) * StressSettings.SOAK_FRACTION))
        request = StepRequest(
            profile=profile,
            rate=rate,
            seconds=StressSettings.FAULT_SECONDS,
            warmup=StressSettings.WARMUP_SECONDS,
            clients=self.clients(rate),
            faults=True,
            restart_at=StressSettings.FAULT_SECONDS // 2 if durable else None,
            label=f"rate{rate}",
        )
        output = self.store.path(round_index, profile, request.label)
        report = self.runner.run(request, output)
        evaluation = self.faults.evaluate(report, restart_expected=durable)
        return {
            "rate": rate,
            "passed": evaluation["passed"],
            "evaluation": evaluation,
            "reports": [{"path": str(output), "sha256": self.store.digest(output)}],
        }


@dataclass
class Finding:
    profile: str
    kind: str
    detail: str

    def to_dict(self) -> dict[str, str]:
        return {"profile": self.profile, "kind": self.kind, "detail": self.detail}


class SummaryComparer:
    def compare(self, baseline: dict[str, Any], candidate: dict[str, Any]) -> list[Finding]:
        findings: list[Finding] = []
        for key, base_profile in baseline["profiles"].items():
            candidate_profile = candidate["profiles"].get(key)
            if candidate_profile is None:
                continue
            kind = base_profile["definition"]["name"].split("-")[0]
            if kind in ("ramp", "durable"):
                findings += self.compare_ramp(key, base_profile, candidate_profile)
            elif kind == "soak":
                findings += self.compare_soak(key, candidate_profile)
            elif kind == "spike":
                findings += self.compare_spike(key, base_profile, candidate_profile)
            elif kind == "faults":
                findings += self.compare_faults(key, candidate_profile)
        return findings

    @staticmethod
    def step_index(rate: Optional[int]) -> Optional[int]:
        steps = StressSettings.RAMP_STEPS
        return steps.index(rate) if rate in steps else None

    def compare_ramp(self, key: str, base: dict[str, Any], candidate: dict[str, Any]) -> list[Finding]:
        findings: list[Finding] = []
        base_maximums = [item["maximumSustainableRate"] for item in base["rounds"]]
        candidate_maximums = [item["maximumSustainableRate"] for item in candidate["rounds"]]
        base_index = min(
            (index for index in map(self.step_index, base_maximums) if index is not None),
            default=None,
        )
        candidate_known = [index for index in map(self.step_index, candidate_maximums)]
        candidate_index = (
            None if any(index is None for index in candidate_known) else min(candidate_known)
        )
        if base_index is not None and (candidate_index is None or base_index - candidate_index > 1):
            findings.append(
                Finding(
                    key,
                    "maximum-sustainable-rate",
                    f"baseline {base_maximums} candidate {candidate_maximums}: more than one step lower",
                )
            )
        common = self.common_rate(base, candidate)
        if common is not None:
            base_values = self.cpu_values(base, common)
            candidate_values = self.cpu_values(candidate, common)
            if base_values and candidate_values:
                mean = sum(base_values) / len(base_values)
                spread = max(base_values) - min(base_values)
                candidate_mean = sum(candidate_values) / len(candidate_values)
                if candidate_mean > mean + spread:
                    findings.append(
                        Finding(
                            key,
                            "cpu-per-success",
                            f"at {common}/s {candidate_mean:.4f} CPU-s exceeds baseline "
                            f"{mean:.4f} plus spread {spread:.4f}",
                        )
                    )
        return findings

    @staticmethod
    def cpu_values(profile: dict[str, Any], rate: int) -> list[float]:
        values = []
        for item in profile["rounds"]:
            for step in item["steps"]:
                if step["rate"] == rate and step["cpu_seconds_per_success"] is not None:
                    values.append(step["cpu_seconds_per_success"])
        return values

    @staticmethod
    def common_rate(base: dict[str, Any], candidate: dict[str, Any]) -> Optional[int]:
        def passed(profile: dict[str, Any]) -> set[int]:
            rounds = [
                {step["rate"] for step in item["steps"] if step["passed"]}
                for item in profile["rounds"]
            ]
            return set.intersection(*rounds) if rounds else set()

        shared = passed(base) & passed(candidate)
        return max(shared) if shared else None

    def compare_soak(self, key: str, candidate: dict[str, Any]) -> list[Finding]:
        return [
            Finding(key, "soak-failure", "the candidate soak failed its plateau or stability check")
            for item in candidate["rounds"]
            if not item["passed"]
        ][:1]

    def compare_faults(self, key: str, candidate: dict[str, Any]) -> list[Finding]:
        return [
            Finding(key, "fault-correctness", "; ".join(item["evaluation"]["reasons"]))
            for item in candidate["rounds"]
            if not item["passed"]
        ][:1]

    def compare_spike(self, key: str, base: dict[str, Any], candidate: dict[str, Any]) -> list[Finding]:
        def recoveries(profile: dict[str, Any]) -> list[Optional[int]]:
            return [item["evaluation"]["recoverySeconds"] for item in profile["rounds"]]

        base_values = recoveries(base)
        candidate_values = recoveries(candidate)
        if any(value is None for value in base_values):
            return []
        slowest = max(base_values)
        if any(value is None or value > slowest for value in candidate_values):
            return [
                Finding(
                    key,
                    "spike-recovery",
                    f"baseline {base_values} candidate {candidate_values}: recovery is longer",
                )
            ]
        return []


class SummaryWriter:
    def __init__(self, meta: dict[str, Any]) -> None:
        self.meta = meta

    def build(
        self, profiles: list[ProfileDefinition], rounds: list[dict[str, dict[str, Any]]]
    ) -> dict[str, Any]:
        return {
            "schemaVersion": 1,
            **self.meta,
            "roundCount": len(rounds),
            "profiles": {
                profile.key: {
                    "definition": profile.to_dict(),
                    "rounds": [round_results[profile.key] for round_results in rounds],
                }
                for profile in profiles
            },
        }

    def markdown(self, summary: dict[str, Any]) -> str:
        lines = [f"# Stress summary", ""]
        for key, value in summary.items():
            if key not in ("profiles", "schemaVersion"):
                lines.append(f"- {key}: {value}")
        for key, profile in summary["profiles"].items():
            lines += ["", f"## {key}", ""]
            for index, item in enumerate(profile["rounds"], start=1):
                lines += [f"### Round {index}", ""]
                lines += self.round_lines(profile["definition"]["name"], item)
        return "\n".join(lines) + "\n"

    def round_lines(self, name: str, item: dict[str, Any]) -> list[str]:
        kind = name.split("-")[0]
        if kind in ("ramp", "durable"):
            lines = [
                "| Offered/s | Successes/s | p50 ms | p95 ms | p99 ms | CPU-s/success | RSS peak MiB | Throttled | Errors | Rejections | Pass |",
                "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
            ]
            for step in item["steps"]:
                lines.append(
                    f"| {step['rate']} | {step['success_rate']:.2f} | {self.number(step['overhead_p50_ms'])} "
                    f"| {self.number(step['overhead_p95_ms'])} | {self.number(step['overhead_p99_ms'])} "
                    f"| {self.number(step['cpu_seconds_per_success'], 4)} "
                    f"| {self.number(None if step['rss_peak_bytes'] is None else step['rss_peak_bytes'] / 1048576, 1)} "
                    f"| {step['throttled_periods']} | {step['errors']} | {step['rejections']} "
                    f"| {'yes' if step['passed'] else 'no'} |"
                )
            lines += ["", f"Maximum sustainable rate: {item['maximumSustainableRate']}/s", ""]
            return lines
        if kind == "soak":
            evaluation = item["evaluation"]
            return [
                f"Rate {item['rate']}/s, passed: {item['passed']}, RSS range ratio "
                f"{evaluation['rssRangeRatio']:.4f}, last-to-first third "
                f"{evaluation['lastToFirstThroughputRatio']:.4f}",
                "",
            ]
        if kind == "spike":
            evaluation = item["evaluation"]
            return [
                f"Schedule {item['plan']['schedule']}; rejected during burst "
                f"{evaluation['rejectedDuringBurst']} of {evaluation['offeredDuringBurst']}; "
                f"pre-burst p99 {evaluation['baselineOverheadP99Ms']:.1f} ms; recovery "
                f"{evaluation['recoverySeconds']} s",
                "",
            ]
        evaluation = item["evaluation"]
        return [
            f"Rate {item['rate']}/s, passed: {item['passed']}; terminal accounting "
            f"{evaluation['terminalAccounting']}; external calls {evaluation['externalCalls']}",
            "",
        ]

    @staticmethod
    def number(value: Optional[float], digits: int = 1) -> str:
        return "n/a" if value is None else f"{value:.{digits}f}"


class StressCommand:
    def run(self, arguments: argparse.Namespace) -> int:
        repo_root = Path(
            subprocess.run(
                ["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True
            ).stdout.strip()
        )
        output = Path(arguments.output).resolve()
        output.mkdir(parents=True, exist_ok=True)
        profiles = ProfileCatalog.definitions(arguments.profiles, arguments.nodes)
        database = PostgresService() if any(p.store == "postgres" for p in profiles) else None
        runner = StepRunner(repo_root, arguments.image_tag, output, database)
        runner.build_image()
        if database is not None:
            database.start()
        try:
            return self.run_campaign(arguments, repo_root, output, profiles, runner)
        finally:
            if database is not None:
                database.stop()

    def run_campaign(
        self,
        arguments: argparse.Namespace,
        repo_root: Path,
        output: Path,
        profiles: list[ProfileDefinition],
        runner: StepRunner,
    ) -> int:
        digest = subprocess.run(
            ["docker", "image", "inspect", "--format", "{{.Id}}", arguments.image_tag],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True, cwd=repo_root
        ).stdout.strip()
        rates = RateSource()
        if arguments.rates_from:
            rates = RateSource.from_summary(json.loads(Path(arguments.rates_from).read_text()))
        campaign = Campaign(runner, ReportStore(output), DiskGuard(), rates)
        rounds = [
            campaign.run_round(round_index, profiles)
            for round_index in range(1, arguments.rounds + 1)
        ]
        meta = {"revision": revision, "imageDigest": digest, "imageTag": arguments.image_tag}
        writer = SummaryWriter(meta)
        summary = writer.build(profiles, rounds)
        (output / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
        (output / "summary.md").write_text(writer.markdown(summary))
        return 0


class CompareCommand:
    def run(self, arguments: argparse.Namespace) -> int:
        baseline = json.loads(Path(arguments.baseline).read_text(encoding="utf-8"))
        candidate = json.loads(Path(arguments.candidate).read_text(encoding="utf-8"))
        findings = SummaryComparer().compare(baseline, candidate)
        print(json.dumps([finding.to_dict() for finding in findings], indent=2))
        return 1 if findings else 0


class Cli:
    def parser(self) -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(description="PERF-21 stress suite")
        commands = parser.add_subparsers(dest="command", required=True)
        run = commands.add_parser("run")
        run.add_argument("--output", required=True)
        run.add_argument("--image-tag", required=True)
        run.add_argument("--profiles", nargs="+", default=list(ProfileCatalog.VOLATILE))
        run.add_argument("--nodes", nargs="+", type=int, default=list(StressSettings.NODE_COUNTS))
        run.add_argument("--rounds", type=int, default=2)
        run.add_argument("--rates-from")
        compare = commands.add_parser("compare")
        compare.add_argument("baseline")
        compare.add_argument("candidate")
        return parser

    def main(self, argv: list[str]) -> int:
        arguments = self.parser().parse_args(argv)
        command = StressCommand() if arguments.command == "run" else CompareCommand()
        try:
            return command.run(arguments)
        except (RuntimeError, ValueError, subprocess.CalledProcessError, OSError) as error:
            print(f"stress suite stopped: {error}", file=sys.stderr)
            return 2


if __name__ == "__main__":
    raise SystemExit(Cli().main(sys.argv[1:]))
