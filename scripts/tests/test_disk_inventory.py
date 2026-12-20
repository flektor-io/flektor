from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from disk_inventory import (
    GIB,
    EntryStats,
    ProjectStats,
    _load_config,
    budget_messages,
    budget_status,
    classify_child,
    collect_roots,
    profile_subtotals_for_child,
    run,
    _profile_details,
    scan_tree,
)


ROOT = Path(__file__).resolve().parents[2]
CLASS_CONFIG = _load_config(ROOT / "scripts" / "config" / "disk-classes.json")


def scan(root: Path, *, time_budget: float = 20.0, clock=time.monotonic):
    project = ProjectStats()
    return scan_tree(
        root,
        deadline=clock() + time_budget,
        project=project,
        clock=clock,
    )


class DiskInventoryTests(unittest.TestCase):
    def test_guard_uses_cached_snapshot_without_scanning(self):
        with tempfile.TemporaryDirectory() as temporary:
            repository = Path(temporary)
            (repository / "scripts" / "config").mkdir(parents=True)
            (repository / "target").mkdir()
            (repository / "scripts" / "config" / "disk-budget.json").write_text(
                '{"formatVersion":1,"projectBudgetGiB":null,"minFreeGiB":null,"alerts":[]}',
                encoding="utf-8",
            )
            snapshot = {
                "formatVersion": 1,
                "capturedAt": "2026-11-16T00:00:00+00:00",
                "project": {"logicalBytes": 0},
                "roots": [],
            }
            (repository / "target" / ".flektor-disk-snapshot.json").write_text(
                json.dumps(snapshot), encoding="utf-8"
            )
            args = argparse.Namespace(
                repository=str(repository), guard=True, enforce=False, json=False,
                refresh=False, time_budget=20.0,
            )

            with patch(
                "disk_inventory.scan_inventory",
                side_effect=AssertionError("guard rescanned"),
            ):
                self.assertEqual(run(args), 0)

    def test_counts_hard_links_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "first.bin").write_bytes(b"first-data")
            (root / "second.bin").write_bytes(b"second-data")

            with patch("disk_inventory._identity", return_value=(1, 2)):
                totals, _, _, errors, partial, _ = scan(root)

            self.assertEqual(errors, [])
            self.assertFalse(partial)
            self.assertEqual(totals.logical_bytes, len(b"first-data"))
            self.assertEqual(totals.file_count, 1)

    def test_reports_profile_subtotals_without_adding_them_to_the_parent(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            profile = root / "debug"
            (profile / "incremental").mkdir(parents=True)
            (profile / "deps").mkdir()
            (profile / "build").mkdir()
            (profile / ".fingerprint").mkdir()
            (profile / "incremental" / "state").write_bytes(b"12345")
            (profile / "deps" / "dep.rlib").write_bytes(b"1234567")
            (profile / "build" / "output").write_bytes(b"12345678901")
            (profile / ".fingerprint" / "record").write_bytes(b"1234567890123")
            (profile / "top-level").write_bytes(b"12345678901234567")

            totals, paths, path_is_dir, errors, partial, _ = scan(root)
            detail = next(iter(_profile_details(Path("debug"), paths, path_is_dir, {"debug"})))

            self.assertEqual(errors, [])
            self.assertFalse(partial)
            self.assertEqual(totals.logical_bytes, 5 + 7 + 11 + 13 + 17)
            self.assertEqual(detail["logicalBytes"], totals.logical_bytes)
            self.assertEqual(
                detail["subtotals"],
                {"incremental": 5, "deps": 7, "build": 11, ".fingerprint": 13},
            )

    def test_symlink_loop_and_external_directory_are_not_followed(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            root = base / "target"
            outside = base / "outside"
            root.mkdir()
            outside.mkdir()
            (outside / "large.bin").write_bytes(b"x" * 1_000_000)
            try:
                (root / "outside-link").symlink_to(outside, target_is_directory=True)
                (root / "loop").symlink_to(root, target_is_directory=True)
            except OSError as error:
                self.skipTest(f"symbolic links are unavailable: {error}")

            totals, _, _, errors, partial, _ = scan(root)

            self.assertEqual(errors, [])
            self.assertFalse(partial)
            self.assertEqual(totals.logical_bytes, 0)
            self.assertEqual(totals.file_count, 0)
            self.assertEqual(totals.reparse_points, 2)

    @unittest.skipUnless(os.name == "nt", "Windows junction behavior")
    def test_windows_junction_is_reported_and_not_followed(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            root = base / "target"
            outside = base / "outside"
            root.mkdir()
            outside.mkdir()
            (outside / "large.bin").write_bytes(b"x" * 1_000_000)
            junction = root / "outside-junction"
            link_literal = "'" + str(junction).replace("'", "''") + "'"
            target_literal = "'" + str(outside).replace("'", "''") + "'"
            command = (
                f"New-Item -ItemType Junction -Path {link_literal} "
                f"-Target {target_literal} | Out-Null"
            )
            result = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    command,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            try:
                totals, _, _, errors, partial, _ = scan(root)
            finally:
                os.rmdir(junction)

            self.assertEqual(errors, [])
            self.assertFalse(partial)
            self.assertEqual(totals.logical_bytes, 0)
            self.assertEqual(totals.file_count, 0)
            self.assertEqual(totals.reparse_points, 1)

    def test_permission_error_is_collected_and_sibling_scan_continues(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            denied = root / "denied"
            denied.mkdir()
            (root / "visible.bin").write_bytes(b"visible")
            real_scandir = os.scandir

            def guarded_scandir(path):
                if Path(path) == denied:
                    raise PermissionError("fixture permission error")
                return real_scandir(path)

            with patch("disk_inventory.os.scandir", side_effect=guarded_scandir):
                totals, _, _, errors, partial, _ = scan(root)

            self.assertFalse(partial)
            self.assertEqual(totals.logical_bytes, len(b"visible"))
            self.assertEqual(len(errors), 1)
            self.assertIn(str(denied), errors[0])

    def test_time_budget_returns_partial_scan_and_unscanned_directories(self):
        class AdvancingClock:
            def __init__(self):
                self.value = 0.0

            def __call__(self):
                self.value += 1.0
                return self.value

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "file.bin").write_bytes(b"payload")
            clock = AdvancingClock()
            totals, _, _, _, partial, unscanned = scan(root, time_budget=0.5, clock=clock)

            self.assertTrue(partial)
            self.assertEqual(totals.logical_bytes, 0)
            self.assertEqual(unscanned, [str(root)])

    def test_classification_uses_conservative_reports_precedence_and_profile_paths(self):
        profile = Path("x86_64-pc-windows-msvc")
        path_is_dir = {profile: True, profile / "debug": True}

        self.assertEqual(
            classify_child(
                Path("profiling"),
                is_directory=True,
                path_is_dir={Path("profiling"): True},
                class_config=CLASS_CONFIG,
                registered_paths=[],
                root_path=Path("/repo/target"),
            ),
            "reports",
        )
        self.assertEqual(
            classify_child(
                profile,
                is_directory=True,
                path_is_dir=path_is_dir,
                class_config=CLASS_CONFIG,
                registered_paths=[],
                root_path=Path("/repo/target"),
            ),
            "cargo-profile",
        )
        self.assertEqual(
            classify_child(
                Path("package"),
                is_directory=True,
                path_is_dir={Path("package"): True},
                class_config=CLASS_CONFIG,
                registered_paths=[],
                root_path=Path("/repo/target"),
            ),
            "cargo-package",
        )
        self.assertEqual(
            classify_child(
                Path("scratch"),
                is_directory=True,
                path_is_dir={Path("scratch"): True},
                class_config=CLASS_CONFIG,
                registered_paths=[Path("/repo/target/scratch/run")],
                root_path=Path("/repo/target"),
            ),
            "scratch-registered",
        )
        self.assertEqual(
            classify_child(
                Path("profiling"),
                is_directory=True,
                path_is_dir={Path("profiling"): True},
                class_config=CLASS_CONFIG,
                registered_paths=[Path("/repo/target/profiling/report.json")],
                root_path=Path("/repo/target"),
            ),
            "reports",
        )

    def test_reports_class_still_emits_subtotals_for_profiling_path(self):
        path_stats = {
            Path("profiling"): EntryStats(logical_bytes=123),
            Path("profiling/deps"): EntryStats(logical_bytes=45),
            Path("debug"): EntryStats(logical_bytes=456),
        }
        path_is_dir = {
            Path("profiling"): True,
            Path("profiling/deps"): True,
            Path("debug"): True,
        }

        profiling_details = profile_subtotals_for_child(
            Path("profiling"),
            path_stats,
            path_is_dir,
            {"profiling", "debug"},
        )
        self.assertEqual(profiling_details[0]["logicalBytes"], 123)
        self.assertEqual(profiling_details[0]["subtotals"]["deps"], 45)
        self.assertEqual(
            profile_subtotals_for_child(
                Path("debug"),
                path_stats,
                path_is_dir,
                {"profiling", "debug"},
            )[0]["logicalBytes"],
            456,
        )

    def test_budget_thresholds_and_enforcement(self):
        config = {
            "formatVersion": 1,
            "projectBudgetGiB": 1,
            "minFreeGiB": None,
            "alerts": [0.70, 0.85, 1.00],
        }
        environment: dict[str, str] = {}
        snapshot = {"project": {"logicalBytes": int(0.69 * GIB)}, "roots": []}
        self.assertEqual(budget_messages(snapshot, config, environment, enforce=False), ([], False))

        snapshot["project"]["logicalBytes"] = int(0.70 * GIB + 0.999999)
        messages, blocked = budget_messages(snapshot, config, environment, enforce=False)
        self.assertEqual(len(messages), 1)
        self.assertIn("warning", messages[0])
        self.assertFalse(blocked)

        snapshot["project"]["logicalBytes"] = int(0.85 * GIB + 0.999999)
        messages, blocked = budget_messages(snapshot, config, environment, enforce=False)
        self.assertEqual(len(messages), 2)
        self.assertFalse(blocked)

        snapshot["project"]["logicalBytes"] = GIB
        messages, blocked = budget_messages(snapshot, config, environment, enforce=False)
        self.assertTrue(any("error" in message for message in messages))
        self.assertFalse(blocked)
        messages, blocked = budget_messages(snapshot, config, environment, enforce=True)
        self.assertTrue(blocked)

    def test_free_space_reserve_override_is_enforced_at_boundary(self):
        config = {"formatVersion": 1, "projectBudgetGiB": None, "minFreeGiB": None, "alerts": []}
        environment = {"FLEKTOR_DISK_MIN_FREE_GIB": "2"}
        snapshot = {"project": {"logicalBytes": 0}, "roots": [{"free_bytes": 2 * GIB}]}

        messages, blocked = budget_messages(snapshot, config, environment, enforce=True)

        self.assertTrue(any("reserve" in message for message in messages))
        self.assertTrue(blocked)

    def test_budget_status_is_reported_for_unconfigured_and_configured_budgets(self):
        self.assertEqual(budget_status([], configured=False), "not configured")
        self.assertEqual(budget_status([], configured=True), "within configured limits")
        self.assertEqual(
            budget_status(["warning: budget"], configured=True), "warning threshold reached"
        )
        self.assertEqual(budget_status(["error: budget"], configured=True), "limit exceeded")

    def test_collects_environment_target_and_worktree_config_roots(self):
        with tempfile.TemporaryDirectory() as temporary:
            repository = Path(temporary)
            subprocess.run(["git", "init", str(repository)], capture_output=True, check=True)
            (repository / ".cargo").mkdir()
            (repository / ".cargo" / "config.toml").write_text(
                '[build]\ntarget-dir = "worktree-target"\n', encoding="utf-8"
            )
            environment_target = repository.parent / f"{repository.name}-external-target"
            cargo_home = repository.parent / f"{repository.name}-cargo-home"
            roots, warnings, resolved_cargo_home = collect_roots(
                repository,
                {"CARGO_TARGET_DIR": str(environment_target), "CARGO_HOME": str(cargo_home)},
            )

            root_paths = {root.path for root in roots}
            self.assertIn(repository.resolve() / "target", root_paths)
            self.assertIn(environment_target.resolve(), root_paths)
            self.assertIn((repository / "worktree-target").resolve(), root_paths)
            self.assertEqual(resolved_cargo_home, cargo_home.resolve())
            self.assertTrue(any("outside the repository" in warning for warning in warnings))


if __name__ == "__main__":
    unittest.main()
