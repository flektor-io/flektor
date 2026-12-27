from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import ci_contention  # noqa: E402


def at(minute: int) -> str:
    return f"2026-12-27T01:{minute:02d}:00Z"


def job(name: str, created: int, started: int, completed: int, conclusion: str = "success", step: str = "Build") -> dict:
    return {
        "name": name,
        "conclusion": conclusion,
        "created_at": at(created),
        "started_at": at(started),
        "completed_at": at(completed),
        "steps": [{"name": step, "conclusion": "success"}],
    }


def record(run_id: int, sha: str, jobs: list[dict], conclusion: str | None = "success", created: int = 0) -> dict:
    return {
        "run": {
            "id": run_id,
            "name": "Rust quality",
            "path": ".github/workflows/rust-quality.yml",
            "event": "pull_request",
            "head_branch": "fix/a",
            "head_sha": sha,
            "status": "completed" if conclusion else "queued",
            "conclusion": conclusion,
            "run_attempt": 1,
            "created_at": at(created),
            "actor": {"login": "someone"},
        },
        "jobs": jobs,
    }


def read(*records: dict) -> list[ci_contention.Run]:
    return [ci_contention.Run.read(item) for item in records]


class ContentionTests(unittest.TestCase):
    def test_nearest_rank_percentiles(self) -> None:
        self.assertEqual(ci_contention.percentile([4, 1, 3, 2], 50), 2)
        self.assertEqual(ci_contention.percentile([1, 2, 3], 95), 3)
        self.assertIsNone(ci_contention.percentile([], 50))

    def test_queue_and_wall_ignore_jobs_without_a_runner(self) -> None:
        unassigned = job("MSRV", 0, 1, 1, "cancelled") | {"steps": []}
        skipped = job("Coverage", 0, 2, 2, "skipped")
        run = read(record(1, "a", [job("Stable validation (static)", 1, 4, 14), unassigned, skipped]))[0]
        self.assertEqual((run.queue, run.wall, run.runner_minutes), (4.0, 10.0, 10.0))

    def test_revisions_separate_green_superseded_and_never_green(self) -> None:
        runs = read(
            record(1, "a", [job("Stable validation (static)", 0, 1, 9, "cancelled")], "cancelled"),
            record(2, "b", [job("Stable validation (static)", 10, 11, 20)], created=10),
        )
        self.assertEqual([state for _, state in ci_contention.revisions(runs)], ["superseded", "green"])
        failed = read(record(3, "c", [job("Documentation validation", 0, 1, 2, "failure")], "failure"))
        ((revision, state),) = ci_contention.revisions(failed)
        self.assertEqual((revision.cohort, state), ("docs-only", "never green"))

    def test_cohorts_follow_the_selected_jobs(self) -> None:
        for name, cohort in (("MSRV (Rust 1.95.0)", "full/SDK"), ("Stable validation (static)", "scoped Rust")):
            ((revision, _),) = ci_contention.revisions(read(record(1, "a", [job(name, 0, 1, 2)])))
            self.assertEqual(revision.cohort, cohort)

    def test_report_counts_cache_restores_and_revision_latency(self) -> None:
        output = ci_contention.report(
            read(record(1, "a", [job("Stable validation (static)", 0, 2, 12, step="Cargo cache restore: miss")]))
        )
        self.assertIn("| Rust quality | Stable validation (static) | 0 | 0 | 1 |", output)
        self.assertIn("| scoped Rust | 1 | 1 | 0 | 0 | 0 | 1: 12.00/12.00 | 10.0 | 1: 2.00/2.00 |", output)

    def test_saved_snapshot_drops_account_data_and_merges_by_attempt(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory, "source.jsonl")
            saved = Path(directory, "saved.jsonl")
            line = json.dumps(record(1, "a", [job("DCO sign-off", 0, 1, 2)]))
            source.write_text(f"{line}\n{line}\n", encoding="utf-8")
            with redirect_stdout(io.StringIO()):
                self.assertEqual(ci_contention.main(["--snapshot", str(source), "--save", str(saved)]), 0)
            self.assertEqual(len(saved.read_text(encoding="utf-8").splitlines()), 1)
            self.assertNotIn("someone", saved.read_text(encoding="utf-8"))

    def test_collection_reads_every_page_and_the_run_attempt(self) -> None:
        paths: list[str] = []

        def api(path: str) -> dict:
            paths.append(path)
            if "/attempts/" in path:
                return {"total_count": 0, "jobs": []}
            page = 2 if path.endswith("page=2") else 1
            return {"total_count": 2, "workflow_runs": [{"id": page, "run_attempt": page}]}

        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        records = ci_contention.collect(api, "o/r", moment, moment)
        self.assertEqual([item["run"]["id"] for item in records], [1, 2])
        self.assertIn("repos/o/r/actions/runs/2/attempts/2/jobs?per_page=100&page=1", paths)

    def test_collection_rejects_a_truncated_listing(self) -> None:
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        with self.assertRaisesRegex(ValueError, "listing limit"):
            ci_contention.collect(lambda _: {"total_count": 1001}, "o/r", moment, moment)


if __name__ == "__main__":
    unittest.main()
