#!/usr/bin/env python3
"""Evaluate the recorded RSS and throughput windows for PERF-15 WP8."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def evaluate(report: dict) -> dict:
    measurement = report["measurements"][0]
    seconds = float(measurement["steadyStateSeconds"])
    if seconds < 1800:
        raise ValueError("the steady-state window must be at least 1800 seconds")
    samples = measurement["process"]["rssSamples"]
    tail = sorted(
        (float(row["elapsedSeconds"]), int(row["rssBytes"]))
        for row in samples
        if seconds / 2 <= float(row["elapsedSeconds"]) <= seconds
    )
    if len(tail) < 2 or tail[0][0] > seconds / 2 + 45 or tail[-1][0] < seconds - 45:
        raise ValueError("RSS samples do not cover the last half of the window")
    if any(right[0] - left[0] > 45 for left, right in zip(tail, tail[1:])):
        raise ValueError("RSS samples contain a gap greater than 45 seconds")
    values = [value for _, value in tail]
    if min(values) <= 0:
        raise ValueError("RSS samples must be positive")
    counts = measurement["successesByMeasurementThird"]
    if len(counts) != 3 or any(not isinstance(count, int) or count < 0 for count in counts):
        raise ValueError("success counts must contain three nonnegative integers")
    if counts[0] == 0:
        raise ValueError("the first third has no successful executions")
    offered = int(measurement["offeredRequests"])
    rejected = int(measurement["rejectedRequests"])
    if offered <= 0 or rejected < 0 or rejected > offered:
        raise ValueError("offered and rejected request counts are invalid")
    client_rejection_ratio = rejected / offered
    reported_generator_limited = bool(measurement["generatorRateLimited"])
    rss_growth = (max(values) - min(values)) / min(values)
    throughput_ratio = counts[2] / counts[0]
    return {
        "steadyStateSeconds": seconds,
        "rssSamplesInLastHalf": len(tail),
        "rssMinimumBytes": min(values),
        "rssMaximumBytes": max(values),
        "rssRangeRatio": rss_growth,
        "rssPlateau": rss_growth <= 0.10,
        "successesByThird": counts,
        "lastToFirstThroughputRatio": throughput_ratio,
        "throughputStable": throughput_ratio >= 0.95,
        "reportedGeneratorRateLimited": reported_generator_limited,
        "clientPoolRejectionRatio": client_rejection_ratio,
        "generatorRateLimited": reported_generator_limited or client_rejection_ratio >= 0.01,
        "sourceDirty": bool(report["git"]["dirty"]),
    }


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: check-sustained.py REPORT.json", file=sys.stderr)
        return 2
    try:
        result = evaluate(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")))
    except (KeyError, IndexError, TypeError, ValueError, OSError) as error:
        print(f"invalid sustained-load evidence: {error}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["rssPlateau"] and result["throughputStable"] and not result["generatorRateLimited"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
