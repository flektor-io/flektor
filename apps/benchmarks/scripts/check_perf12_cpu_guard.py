#!/usr/bin/env python3
"""Check the PERF-12 Linux B39 upper-bound CPU regression lane."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


BASELINE_CPU_SECONDS_PER_SUCCESS = 0.1958
MAX_REGRESSION_RATIO = 1.20
MINIMUM_SUCCESS_COUNT = 450


def assess(report: dict[str, Any]) -> dict[str, float | int]:
    """Validate the reference cell and return its client-adjusted process CPU result."""
    measurements = report.get("measurements")
    if not isinstance(measurements, list) or len(measurements) != 1:
        raise ValueError("expected one B39 measurement")
    row = measurements[0]
    if not isinstance(row, dict):
        raise ValueError("B39 measurement must be an object")

    expected = {
        "lane": "decision_load",
        "nodesRequested": 120,
        "responseBytes": 10_240,
        "targetRateCallsPerSecond": 10,
        "clientPool": 20,
        "vcpus": 4,
    }
    for field, value in expected.items():
        if row.get(field) != value:
            raise ValueError(f"PERF-12 CPU guard requires {field}={value}")

    if report.get("benchmark") != "decision_load":
        raise ValueError("PERF-12 CPU guard requires the B39 decision_load lane")
    if (
        report.get("profile") != "release"
        or report.get("targetTriple") != "aarch64-unknown-linux-gnu"
    ):
        raise ValueError("PERF-12 CPU guard requires an aarch64 Linux release report")
    if report.get("allocator") != "jemalloc":
        raise ValueError("PERF-12 CPU guard requires the qualified jemalloc allocator")
    host = report.get("host")
    http_destination = host.get("httpDestination") if isinstance(host, dict) else None
    if (
        not isinstance(http_destination, dict)
        or http_destination.get("maxConcurrent") != 64
        or http_destination.get("requestsPerSecond") != 0
    ):
        raise ValueError(
            "PERF-12 CPU guard requires 64 concurrent HTTP requests and no destination spacing"
        )
    if row.get("generatorRateLimited") is not False:
        raise ValueError("PERF-12 CPU guard requires the generator to meet its offer rate")
    if row.get("errorCount") != 0 or row.get("rejectedRequests") != 0:
        raise ValueError("PERF-12 CPU guard requires zero Host errors and client rejections")

    successes = row.get("successCount")
    if not isinstance(successes, int) or successes < MINIMUM_SUCCESS_COUNT:
        raise ValueError(
            f"PERF-12 CPU guard requires at least {MINIMUM_SUCCESS_COUNT} successes"
        )

    process = row.get("process")
    if not isinstance(process, dict):
        raise ValueError("B39 process CPU report is missing")
    thread_cpu = process.get("threadCpuMillisByName")
    if not isinstance(thread_cpu, dict) or not isinstance(thread_cpu.get("bench-client"), int):
        raise ValueError("PERF-12 CPU guard requires dedicated bench-client threads")
    if process.get("clientThreads", 0) < 1:
        raise ValueError("PERF-12 CPU guard requires a dedicated client runtime")

    process_cpu_millis = process.get("cpuMillis")
    if not isinstance(process_cpu_millis, int):
        raise ValueError("B39 parent-process CPU is missing")
    host_runtime_cpu_millis = max(
        0, process_cpu_millis - thread_cpu["bench-client"]
    )
    cpu_seconds_per_success = host_runtime_cpu_millis / 1_000 / successes
    maximum = BASELINE_CPU_SECONDS_PER_SUCCESS * MAX_REGRESSION_RATIO
    if cpu_seconds_per_success > maximum:
        raise ValueError(
            f"PERF-12 CPU regression: {cpu_seconds_per_success:.4f} CPU-s/success "
            f"exceeds {maximum:.4f}"
        )

    return {
        "successes": successes,
        "process_cpu_seconds_per_success": process_cpu_millis / 1_000 / successes,
        "host_runtime_upper_bound_cpu_seconds_per_success": cpu_seconds_per_success,
        "guard_limit_cpu_seconds_per_success": maximum,
    }


def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {Path(sys.argv[0]).name} <b39-report.json>", file=sys.stderr)
        return 2
    try:
        report = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
        result = assess(report)
    except (OSError, json.JSONDecodeError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
