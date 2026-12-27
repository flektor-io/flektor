#!/usr/bin/env python3
"""Measure GitHub Actions queue, runtime, cache and pull request revision latency (RFC IMP-17)."""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable

FAILURES = {"failure", "timed_out", "startup_failure", "action_required"}
GREEN = {"success", "skipped", "neutral"}
CACHE_STEP = "Cargo cache restore: "
# A single workflow-run listing returns at most this many results for a filtered query.
LISTING_LIMIT = 1000


def parse_time(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def minutes(start: datetime, end: datetime) -> float:
    return max((end - start).total_seconds(), 0.0) / 60


def percentile(values: Iterable[float], rank: int) -> float | None:
    """Nearest-rank percentile, so a small sample can report its maximum."""
    ordered = sorted(values)
    return ordered[math.ceil(rank / 100 * len(ordered)) - 1] if ordered else None


def spread(values: list[float]) -> str:
    if not values:
        return "0: —/—"
    return f"{len(values)}: {percentile(values, 50):.2f}/{percentile(values, 95):.2f}"


@dataclass(frozen=True)
class Job:
    name: str
    conclusion: str | None
    created: datetime
    started: datetime | None
    completed: datetime | None
    steps: tuple[str, ...]

    @classmethod
    def read(cls, raw: dict) -> Job:
        # A job without a runner has no timing, although the API can fill in its start time.
        assigned = raw.get("conclusion") != "skipped" and bool(raw.get("steps"))
        return cls(
            raw["name"],
            raw.get("conclusion"),
            parse_time(raw["created_at"]),
            parse_time(raw.get("started_at")) if assigned else None,
            parse_time(raw.get("completed_at")) if assigned else None,
            tuple(s["name"] for s in raw.get("steps") or () if s.get("conclusion") != "skipped"),
        )

    @property
    def execution(self) -> float | None:
        return minutes(self.started, self.completed) if self.started and self.completed else None


@dataclass(frozen=True)
class Run:
    workflow: str
    event: str
    branch: str
    sha: str
    status: str
    conclusion: str | None
    attempt: int
    created: datetime
    jobs: tuple[Job, ...]

    @classmethod
    def read(cls, raw: dict) -> Run:
        run = raw["run"]
        # Managed CodeQL names each run after its pull request, so group it by path.
        dynamic = run["path"].startswith("dynamic/")
        return cls(
            run["path"].rsplit("/", 1)[-1] if dynamic else run["name"],
            run["event"],
            run["head_branch"] or "",
            run["head_sha"],
            run["status"],
            run.get("conclusion"),
            run.get("run_attempt", 1),
            parse_time(run["created_at"]),
            tuple(Job.read(job) for job in raw["jobs"]),
        )

    @property
    def for_pull_request(self) -> bool:
        return self.event == "pull_request" or self.branch.startswith("refs/pull/")

    @property
    def queue(self) -> float | None:
        starts = [job.started for job in self.jobs if job.started]
        return minutes(self.created, min(starts)) if starts else None

    @property
    def wall(self) -> float | None:
        timed = [job for job in self.jobs if job.started and job.completed]
        if self.status != "completed" or not timed:
            return None
        return minutes(min(job.started for job in timed), max(job.completed for job in timed))

    @property
    def runner_minutes(self) -> float:
        return sum(job.execution or 0.0 for job in self.jobs)


@dataclass(frozen=True)
class Revision:
    """Every pull request run for one head commit."""

    sha: str
    runs: tuple[Run, ...]

    @property
    def created(self) -> datetime:
        return min(run.created for run in self.runs)

    @property
    def green(self) -> bool:
        return all(run.status == "completed" and run.conclusion in GREEN for run in self.runs)

    @property
    def completed(self) -> datetime:
        ends = [job.completed for run in self.runs for job in run.jobs if job.completed]
        return max(ends, default=self.created)

    @property
    def runner_minutes(self) -> float:
        return sum(run.runner_minutes for run in self.runs)

    @property
    def cohort(self) -> str:
        """Classify by the jobs that were selected, which is what spends runner time."""
        ran = {(run.workflow, job.name) for run in self.runs for job in run.jobs if job.conclusion != "skipped"}
        names = {name for _, name in ran}
        if any(name.startswith("MSRV") for name in names) or any(
            workflow == "SDK quality" and name != "SDK change selection" for workflow, name in ran
        ):
            return "full/SDK"
        if any(name.startswith("Stable validation") for name in names):
            return "scoped Rust"
        if "Documentation validation" in names:
            return "docs-only"
        return "other"


def revisions(runs: Iterable[Run]) -> list[tuple[Revision, str]]:
    """Pair each pull request revision with green, superseded, pending or never green."""
    by_sha: dict[str, list[Run]] = defaultdict(list)
    for run in runs:
        if run.for_pull_request:
            by_sha[run.sha].append(run)
    found = sorted((Revision(sha, tuple(group)) for sha, group in by_sha.items()), key=lambda r: r.created)

    def branch(revision: Revision) -> str:
        return next((run.branch for run in revision.runs if run.event == "pull_request"), revision.sha)

    latest = {branch(revision): revision.sha for revision in found}
    result = []
    for revision in found:
        if revision.green:
            state = "green"
        elif latest[branch(revision)] != revision.sha:
            state = "superseded"
        elif any(run.status != "completed" for run in revision.runs):
            state = "pending"
        else:
            state = "never green"
        result.append((revision, state))
    return result


def table(header: str, rows: Iterable[Iterable[object]]) -> list[str]:
    columns = header.split("|")
    lines = [" | ".join(columns), " | ".join(["---"] * len(columns))]
    lines += [" | ".join(str(cell) for cell in row) for row in rows]
    return [f"| {line} |" for line in lines] + [""]


def report(runs: list[Run]) -> str:
    workflows: dict[str, list[Run]] = defaultdict(list)
    jobs: dict[tuple[str, str], list[Job]] = defaultdict(list)
    caches: dict[tuple[str, str], Counter] = defaultdict(Counter)
    for run in runs:
        workflows[run.workflow].append(run)
        for job in run.jobs:
            if job.conclusion == "skipped":
                continue
            jobs[run.workflow, job.name].append(job)
            for step in job.steps:
                if step.startswith(CACHE_STEP):
                    caches[run.workflow, job.name][step.removeprefix(CACHE_STEP)] += 1

    def rate(conclusions: list[str | None]) -> str:
        ended = [c for c in conclusions if c not in (None, "skipped", "cancelled", "neutral")]
        return f"{sum(c in FAILURES for c in ended)}/{len(ended)}" if ended else "—"

    lines = [f"Observed {len(runs)} runs.", "", "### Workflows", ""]
    lines += table(
        "Workflow|Runs|Failures|Cancelled|Reruns|Queue n: p50/p95|Wall n: p50/p95|Runner-minutes",
        (
            (
                name,
                len(group),
                rate([run.conclusion for run in group]),
                sum(run.conclusion == "cancelled" for run in group),
                sum(run.attempt > 1 for run in group),
                spread([run.queue for run in group if run.queue is not None]),
                spread([run.wall for run in group if run.wall is not None]),
                f"{sum(run.runner_minutes for run in group):.1f}",
            )
            for name, group in sorted(workflows.items())
        ),
    )
    lines += ["### Jobs", ""]
    lines += table(
        "Workflow|Job|Jobs|Failures|Cancelled|Queue n: p50/p95|Execution n: p50/p95|Runner-minutes",
        (
            (
                workflow,
                name,
                len(group),
                rate([job.conclusion for job in group]),
                sum(job.conclusion == "cancelled" for job in group),
                spread([minutes(job.created, job.started) for job in group if job.started]),
                spread([job.execution for job in group if job.execution is not None]),
                f"{sum(job.execution or 0.0 for job in group):.1f}",
            )
            for (workflow, name), group in sorted(jobs.items())
        ),
    )
    lines += ["### Cargo cache restores", ""]
    lines += table(
        "Workflow|Job|Exact|Prefix|Miss",
        (
            (workflow, name, seen["exact"], seen["prefix"], seen["miss"])
            for (workflow, name), seen in sorted(caches.items())
        ),
    )

    found = revisions(runs)
    lines += ["### Pull request revisions", ""]
    rows = []
    for cohort in ("docs-only", "scoped Rust", "full/SDK", "other"):
        group = [(revision, state) for revision, state in found if revision.cohort == cohort]
        states = Counter(state for _, state in group)
        green = [revision for revision, state in group if state == "green"]
        finished = [revision for revision, state in group if state in ("green", "never green")]
        waits = [
            min(queued)
            for revision, _ in group
            if (queued := [r.queue for r in revision.runs if r.workflow == "Rust quality" and r.queue is not None])
        ]
        rows.append(
            (
                cohort,
                len(group),
                states["green"],
                states["superseded"],
                states["never green"],
                states["pending"],
                spread([minutes(r.created, r.completed) for r in green]),
                f"{sum(r.runner_minutes for r in finished) / len(finished):.1f}" if finished else "—",
                spread(waits),
            )
        )
    lines += table(
        "Cohort|Revisions|Green|Superseded|Never green|Pending|To green n: p50/p95"
        "|Runner-minutes per finished|Rust first runner wait n: p50/p95",
        rows,
    )
    return "\n".join(lines)


def gh_api(path: str) -> dict:
    result = subprocess.run(["gh", "api", path], check=True, capture_output=True, text=True)
    return json.loads(result.stdout)


def paginate(api: Callable[[str], dict], path: str, key: str) -> list[dict]:
    items: list[dict] = []
    separator = "&" if "?" in path else "?"
    page = 1
    while True:
        response = api(f"{path}{separator}per_page=100&page={page}")
        items += response[key]
        if not response[key] or len(items) >= response["total_count"]:
            return items
        page += 1


def collect(api: Callable[[str], dict], repository: str, since: datetime, until: datetime) -> list[dict]:
    window = f"{since:%Y-%m-%dT%H:%M:%SZ}..{until:%Y-%m-%dT%H:%M:%SZ}"
    path = f"repos/{repository}/actions/runs?created={window}"
    total = api(f"{path}&per_page=1")["total_count"]
    if total > LISTING_LIMIT:
        raise ValueError(f"{total} runs exceed the listing limit of {LISTING_LIMIT}; narrow the window")
    records = []
    for run in paginate(api, path, "workflow_runs"):
        jobs = paginate(api, f"repos/{repository}/actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs", "jobs")
        records.append({"run": run, "jobs": jobs})
    return records


def compact(record: dict) -> dict:
    """Keep only the fields the report reads, so a snapshot carries no account data."""
    run_keys = ("id", "name", "path", "event", "head_branch", "head_sha", "status", "conclusion", "run_attempt", "created_at")
    job_keys = ("name", "conclusion", "created_at", "started_at", "completed_at")
    jobs = []
    for job in record["jobs"]:
        steps = [{"name": s["name"], "conclusion": s.get("conclusion")} for s in job.get("steps") or ()]
        jobs.append({key: job.get(key) for key in job_keys} | {"steps": steps})
    return {"run": {key: record["run"].get(key) for key in run_keys}, "jobs": jobs}


def read_snapshots(paths: Iterable[Path]) -> list[dict]:
    """Merge snapshots by run and attempt, so evidence survives deleted runs."""
    records = {}
    for path in paths:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                record = json.loads(line)
                records[record["run"]["id"], record["run"].get("run_attempt", 1)] = record
    return list(records.values())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", help="owner/name to read through `gh api`")
    parser.add_argument("--days", type=int, default=14, help="window to read, ending now")
    parser.add_argument("--snapshot", type=Path, action="append", default=[], help="JSON Lines from --save")
    parser.add_argument("--save", type=Path, help="write the merged observations")
    args = parser.parse_args(argv)
    if not args.repository and not args.snapshot:
        parser.error("pass --repository, --snapshot, or both")
    try:
        records = read_snapshots(args.snapshot)
        if args.repository:
            until = datetime.now(timezone.utc)
            fresh = collect(gh_api, args.repository, until - timedelta(days=args.days), until)
            merged = {(r["run"]["id"], r["run"].get("run_attempt", 1)): r for r in records + fresh}
            records = list(merged.values())
        records = [compact(record) for record in records]
        if args.save:
            args.save.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records), encoding="utf-8")
        print(report([Run.read(record) for record in records]))
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"CI contention report failed: {getattr(error, 'stderr', None) or error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
