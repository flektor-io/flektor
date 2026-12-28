from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from fnmatch import fnmatchcase
from pathlib import Path

import yaml

from control_cadence import TABLE_PATH, is_current, latest_success, parse_controls


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
NOW = datetime(2026, 12, 28, 12, tzinfo=timezone.utc)


def parsed_events(text: str) -> dict:
    document = yaml.safe_load(text)
    # YAML 1.1 reads the key `on` as a boolean.
    events = document.get("on", document.get(True))
    return {events: None} if isinstance(events, str) else events


def run(conclusion: str, age_days: float, event: str = "schedule", run_id: int = 1) -> dict:
    started = (NOW - timedelta(days=age_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"id": run_id, "head_sha": "a" * 40, "run_started_at": started, "conclusion": conclusion, "event": event}


class ControlCadenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.controls = {item.workflow: item for item in parse_controls(TABLE_PATH.read_text(encoding="utf-8"))}
        self.security = (WORKFLOWS / "security.yml").read_text(encoding="utf-8")

    def test_advertised_triggers_match_the_workflow_files(self) -> None:
        actual = {
            path.name: frozenset(parsed_events(path.read_text(encoding="utf-8")))
            for path in WORKFLOWS.glob("*.yml")
        }

        self.assertEqual({name: control.triggers for name, control in self.controls.items()}, actual)

    def test_a_removed_schedule_contradicts_the_advertised_control(self) -> None:
        without = self.security.replace('  schedule:\n', "").replace('    - cron: "23 6 * * 1"\n', "")

        self.assertNotEqual(frozenset(parsed_events(without)), self.controls["security.yml"].triggers)

    def test_the_audit_runs_once_a_week(self) -> None:
        schedule = parsed_events(self.security)["schedule"]

        self.assertEqual(len(schedule), 1)
        day_of_month, month, day_of_week = schedule[0]["cron"].split()[2:]
        self.assertEqual((day_of_month, month), ("*", "*"))
        self.assertRegex(day_of_week, r"^[0-6]$")

    def test_a_manifest_pull_request_selects_the_audit_and_an_unrelated_one_does_not(self) -> None:
        patterns = parsed_events(self.security)["pull_request"]["paths"]

        def selected(path: str) -> bool:
            return any(fnmatchcase(path, pattern) for pattern in patterns)

        self.assertTrue(selected("engine/core/Cargo.toml"))
        self.assertTrue(selected("Cargo.lock"))
        self.assertFalse(selected("engine/core/src/lib.rs"))

    def test_only_scheduled_or_manual_successes_refresh_the_evidence(self) -> None:
        receipt = latest_success(
            [
                run("success", 9, run_id=1),
                run("skipped", 1, run_id=2),
                run("failure", 1, run_id=3),
                run("success", 0.5, event="pull_request", run_id=4),
            ]
        )

        self.assertEqual(receipt.run_id, 1)
        self.assertFalse(is_current(self.controls["security.yml"], receipt, NOW))

    def test_a_manual_run_recovers_a_missed_interval(self) -> None:
        control = self.controls["security.yml"]

        self.assertFalse(is_current(control, latest_success([run("success", 15)]), NOW))
        self.assertTrue(
            is_current(control, latest_success([run("success", 0, event="workflow_dispatch")]), NOW)
        )

    def test_no_run_is_pending(self) -> None:
        self.assertFalse(is_current(self.controls["security.yml"], latest_success([]), NOW))


if __name__ == "__main__":
    unittest.main()
