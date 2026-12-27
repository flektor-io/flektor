from __future__ import annotations

import datetime as dt
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import scratch_registry as registry


UTC = dt.timezone.utc


class ScratchRegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.repository = Path(self.temporary.name) / "repo"
        self.repository.mkdir()
        (self.repository / "scripts" / "config").mkdir(parents=True)
        (self.repository / "scripts" / "config" / "disk-budget.json").write_text(
            json.dumps({
                "formatVersion": 1,
                "projectBudgetGiB": None,
                "minFreeGiB": None,
                "alerts": [],
                "scratchFinishedRetentionDays": 7,
                "scratchReportRetentionDays": 30,
            }),
            encoding="utf-8",
        )
        (self.repository / "target").mkdir()
        self.scratch_root = self.repository / "target" / "scratch"
        self.scratch_root.mkdir()
        self.environment = {"FLEKTOR_SCRATCH_ROOT": str(self.scratch_root)}

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def register_finished(
        self,
        path: Path,
        *,
        owner: str = "TEST-00",
        kind: str = "scratch",
        old_days: int = 40,
    ) -> None:
        path.mkdir(parents=True, exist_ok=True)
        registry.register(
            path,
            owner=owner,
            purpose="test scratch fixture",
            checkout=self.repository,
            kind=kind,
            repository_root=self.repository,
        )
        (path / "payload.bin").write_bytes(b"scratch payload")
        registry.finish(path, ok=True, repository_root=self.repository)
        state_path = registry.registry_path(self.repository)
        state = json.loads(state_path.read_text(encoding="utf-8"))
        entry = next(item for item in state["entries"] if item["path"] == str(path))
        entry["last_success_at"] = (
            dt.datetime.now(UTC) - dt.timedelta(days=old_days)
        ).replace(microsecond=0).isoformat().replace("+00:00", "Z")
        state_path.write_text(json.dumps(state), encoding="utf-8")

    def test_register_and_finish_update_atomic_registry_state(self) -> None:
        path = self.scratch_root / "run"
        path.mkdir()

        entry = registry.register(
            path,
            owner="DEV-00",
            purpose="measurement targets",
            checkout=self.repository,
            repository_root=self.repository,
        )
        self.assertEqual(entry["status"], "running")
        self.assertEqual(entry["pid"], os.getpid())
        self.assertIsNone(entry["last_success_at"])

        finished = registry.finish(path, ok=True, repository_root=self.repository)
        self.assertEqual(finished["status"], "finished")
        self.assertNotIn("pid", finished)
        self.assertIsNotNone(finished["last_success_at"])
        self.assertEqual(list(self.repository.joinpath("target").glob(".*.tmp")), [])

    def test_concurrent_registrations_preserve_every_entry(self) -> None:
        failures: list[BaseException] = []

        def add(index: int) -> None:
            try:
                path = self.scratch_root / f"run-{index}"
                path.mkdir()
                registry.register(
                    path,
                    owner="TEST-00",
                    purpose=f"concurrent fixture {index}",
                    checkout=self.repository,
                    repository_root=self.repository,
                )
            except BaseException as error:
                failures.append(error)

        threads = [threading.Thread(target=add, args=(index,)) for index in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(failures, [])
        state = json.loads(registry.registry_path(self.repository).read_text(encoding="utf-8"))
        self.assertEqual(len(state["entries"]), 8)

    def test_preview_lists_only_old_finished_registered_scratch(self) -> None:
        eligible = self.scratch_root / "eligible"
        self.register_finished(eligible)
        retained = self.scratch_root / "retained"
        self.register_finished(retained)
        registry.set_retain(retained, retain=True, repository_root=self.repository)
        active = self.scratch_root / "active"
        active.mkdir()
        registry.register(
            active,
            owner="TEST-00",
            purpose="active fixture",
            checkout=self.repository,
            repository_root=self.repository,
        )
        replaced = self.scratch_root / "symlinked"
        self.register_finished(replaced)
        outside = Path(self.temporary.name) / "outside"
        outside.mkdir()
        (outside / "keep.bin").write_bytes(b"external")
        (replaced / "payload.bin").unlink()
        replaced.rmdir()
        try:
            replaced.symlink_to(outside, target_is_directory=True)
        except OSError as error:
            self.skipTest(f"symbolic links are unavailable: {error}")
        unregistered = self.scratch_root / "unregistered"
        unregistered.mkdir()
        debug = self.repository / "target" / "debug"
        debug.mkdir()
        (debug / "keep.rlib").write_bytes(b"build output")
        with self.assertRaises(registry.RegistryError):
            registry.register(
                debug,
                owner="TEST-00",
                purpose="must stay protected",
                checkout=self.repository,
                repository_root=self.repository,
            )

        preview = registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual([item["path"] for item in preview["candidates"]], [str(eligible)])
        reasons = {item["path"]: item["reason"] for item in preview["needsHumanDecision"]}
        self.assertIn("retained evidence", reasons[str(retained)])
        self.assertIn("running", reasons[str(active)])
        self.assertIn("link", reasons[str(replaced)])
        self.assertIn("unregistered", reasons[str(unregistered)])
        self.assertTrue(debug.joinpath("keep.rlib").exists())

        applied = registry.apply_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual([item["result"] for item in applied["results"]], ["deleted"])
        self.assertFalse(eligible.exists())
        self.assertTrue(retained.exists())
        self.assertTrue(active.exists())
        self.assertTrue(outside.joinpath("keep.bin").exists())
        self.assertTrue(debug.joinpath("keep.rlib").exists())
        self.assertTrue((self.repository / "target" / ".flektor-scratch.log").is_file())

    def test_refuses_path_outside_designated_scratch_root(self) -> None:
        outside = Path(self.temporary.name) / "external" / "run"
        self.register_finished(outside)

        preview = registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual(preview["candidates"], [])
        decision = next(item for item in preview["needsHumanDecision"] if item["path"] == str(outside))
        self.assertIn("outside", decision["reason"])

    def test_refuses_recent_success_live_pid_and_uncertain_build_process(self) -> None:
        recent = self.scratch_root / "recent"
        self.register_finished(recent, old_days=1)
        live = self.scratch_root / "live-pid"
        self.register_finished(live)
        live_state = json.loads(registry.registry_path(self.repository).read_text(encoding="utf-8"))
        next(item for item in live_state["entries"] if item["path"] == str(live))["pid"] = os.getpid()
        registry.registry_path(self.repository).write_text(json.dumps(live_state), encoding="utf-8")
        uncertain = self.scratch_root / "uncertain"
        self.register_finished(uncertain)

        preview = registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda path: (path == uncertain, "active cargo process" if path == uncertain else None),
        )

        self.assertEqual(preview["candidates"], [])
        reasons = {item["path"]: item["reason"] for item in preview["needsHumanDecision"]}
        self.assertIn("retention", reasons[str(recent)])
        self.assertIn("live registry process", reasons[str(live)])
        self.assertIn("cargo", reasons[str(uncertain)])

    def test_apply_rechecks_path_replaced_by_symlink_after_preview(self) -> None:
        path = self.scratch_root / "run"
        self.register_finished(path)
        outside = Path(self.temporary.name) / "outside"
        outside.mkdir()
        (outside / "keep.txt").write_text("keep", encoding="utf-8")
        registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )
        (path / "payload.bin").unlink()
        path.rmdir()
        path.symlink_to(outside, target_is_directory=True)

        applied = registry.apply_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertTrue(applied["results"][0]["result"].startswith("rejected:"))
        self.assertTrue((outside / "keep.txt").exists())
        log = self.repository / "target" / ".flektor-scratch.log"
        recorded = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(recorded[0]["path"], str(path))
        self.assertTrue(recorded[0]["result"].startswith("rejected:"))

    def test_apply_deletes_only_paths_listed_in_preview(self) -> None:
        previewed = self.scratch_root / "previewed"
        self.register_finished(previewed)
        registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )
        late = self.scratch_root / "late"
        self.register_finished(late)

        applied = registry.apply_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual([item["path"] for item in applied["results"]], [str(previewed)])
        self.assertFalse(previewed.exists())
        self.assertTrue(late.exists())

    def test_failed_run_without_prior_success_is_never_a_candidate(self) -> None:
        path = self.scratch_root / "failed"
        path.mkdir()
        registry.register(
            path,
            owner="TEST-00",
            purpose="failed first run",
            checkout=self.repository,
            repository_root=self.repository,
        )
        registry.finish(path, ok=False, repository_root=self.repository)

        preview = registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual(preview["candidates"], [])
        decision = next(item for item in preview["needsHumanDecision"] if item["path"] == str(path))
        self.assertIn("no successful use", decision["reason"])

    def test_report_kind_uses_30_day_retention(self) -> None:
        recent_report = self.scratch_root / "report"
        self.register_finished(recent_report, kind="report", old_days=10)

        preview = registry.preview_cleanup(
            self.repository,
            environment=self.environment,
            process_check=lambda _: (False, None),
        )

        self.assertEqual(preview["candidates"], [])
        decision = next(item for item in preview["needsHumanDecision"] if item["path"] == str(recent_report))
        self.assertIn("30-day", decision["reason"])

    def test_clean_apply_requires_explicit_yes(self) -> None:
        from disk_inventory import build_parser, run

        args = build_parser().parse_args(["--repository", str(self.repository), "--clean-apply"])
        with self.assertRaises(registry.RegistryError):
            run(args)

    def test_windows_process_inspection_fails_closed_for_active_or_unknown_builds(self) -> None:
        active = type("Completed", (), {"returncode": 0, "stdout": '"cargo.exe","123","Console","1","10 K"\n'})()
        unknown = type("Completed", (), {"returncode": 1, "stdout": ""})()
        idle = type("Completed", (), {"returncode": 0, "stdout": '"python.exe","123","Console","1","10 K"\n'})()
        path = self.scratch_root / "target"

        with patch("scratch_registry.subprocess.run", return_value=active):
            busy, reason = registry._windows_process_uses_path(path)
        self.assertTrue(busy)
        self.assertIn("cargo", reason or "")

        with patch("scratch_registry.subprocess.run", return_value=unknown):
            busy, reason = registry._windows_process_uses_path(path)
        self.assertTrue(busy)
        self.assertIn("could not inspect", reason or "")

        with patch("scratch_registry.subprocess.run", return_value=idle):
            busy, reason = registry._windows_process_uses_path(path)
        self.assertFalse(busy)
        self.assertIsNone(reason)


if __name__ == "__main__":
    unittest.main()
