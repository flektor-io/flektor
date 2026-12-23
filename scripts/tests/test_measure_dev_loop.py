from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from measure_dev_loop import (
    ROOT,
    RunResult,
    ScenarioResult,
    apply_edit,
    detect_zero_tests,
    ensure_not_busy,
    list_build_processes,
    load_catalog,
    median_range,
    parse_cargo_output,
    process_text,
    render_session,
    require_clean_worktree,
    revert_edit,
    run_git_patch,
    run_measurements,
    worktree_is_clean,
)


def initialize_repository(path: Path) -> None:
    subprocess.run(["git", "init", str(path)], capture_output=True, check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Script Test"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "script-test@example.invalid"], check=True)
    (path / "probe.txt").write_text("alpha\nbeta\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "probe.txt"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "fixture"], capture_output=True, check=True)


class DevLoopMeasurementTests(unittest.TestCase):
    def test_measurement_registers_its_scratch_path_and_finishes_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            scratch = Path(directory) / "scratch"
            args = type("Args", (), {"scratch": scratch})()
            with (
                patch("measure_dev_loop.register_scratch") as register,
                patch("measure_dev_loop.finish_scratch") as finish,
                patch("measure_dev_loop._run_measurements_impl", return_value=0),
            ):
                self.assertEqual(run_measurements(args), 0)

            register.assert_called_once_with(
                scratch.resolve(),
                owner="DEV-00",
                purpose="development loop measurement worktree, logs, and Cargo targets",
                checkout=Path(__file__).resolve().parents[2],
            )
            finish.assert_called_once_with(scratch.resolve(), ok=True)

    def test_patch_apply_and_revert_round_trip_on_a_temporary_repository(self) -> None:
        patch = (
            "diff --git a/probe.txt b/probe.txt\n"
            "--- a/probe.txt\n"
            "+++ b/probe.txt\n"
            "@@ -1,2 +1,2 @@\n"
            " alpha\n"
            "-beta\n"
            "+gamma\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            initialize_repository(repository)

            apply_edit(repository, patch)
            self.assertEqual((repository / "probe.txt").read_text(encoding="utf-8"), "alpha\ngamma\n")
            require_clean_worktree(repository, has_edit=True)
            self.assertFalse(worktree_is_clean(repository))

            revert_edit(repository, patch)

            self.assertEqual((repository / "probe.txt").read_text(encoding="utf-8"), "alpha\nbeta\n")
            require_clean_worktree(repository, has_edit=False)
            self.assertTrue(worktree_is_clean(repository))

    def test_median_and_range_are_computed_for_successful_samples(self) -> None:
        self.assertEqual(median_range([5.0, 1.0, 3.0]), (3.0, 1.0, 5.0))
        self.assertEqual(median_range([]), (None, None, None))

    def test_failed_scenarios_are_reported_without_a_median(self) -> None:
        result = ScenarioResult(
            "D17",
            runs=[RunResult("failed", ["cargo", "run"], 1.25, 1, "out.log", "err.log", "")],
            status="failed",
            note="assembly did not complete",
        )

        markdown = render_session(
            commit="0123456789abcdef",
            worktree_clean=True,
            environment={"rustc": "rustc test", "cargo": "cargo test", "host": "x86_64-test"},
            machine={"cpu": "test CPU", "logical_cpus": "1", "ram_gib": "1.00", "os": "test OS", "storage": "test storage"},
            note="test note",
            busy=[],
            busy_overridden=False,
            results=[result],
            timing_notes={},
        )

        self.assertIn("| D17 failed | 1 | failed | — | 0/0 | — |", markdown)

    def test_zero_tests_are_detected_from_running_and_result_lines(self) -> None:
        self.assertTrue(detect_zero_tests("running 0 tests\n"))
        self.assertTrue(detect_zero_tests("test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out"))
        self.assertFalse(detect_zero_tests("running 1 test\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out"))

    def test_test_counts_and_cargo_units_are_parsed(self) -> None:
        parsed = parse_cargo_output(
            "Fresh serde v1.0.0\nChecking flektor v1.0.0\n"
            "test result: ok. 4 passed; 1 failed; 2 ignored; 0 measured; 0 filtered out\n"
        )
        self.assertEqual(parsed["fresh_units"], 1)
        self.assertEqual(parsed["dirty_units"], 1)
        self.assertEqual(parsed["tests_run"], 5)
        self.assertEqual(parsed["ignored"], 2)

    def test_busy_builds_are_refused_unless_explicitly_overridden(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "another cargo/rustc build is active"):
            ensure_not_busy(False, ["cargo.exe"])
        self.assertEqual(ensure_not_busy(True, ["rustc.exe"]), (["rustc.exe"], True))

    def test_a_localized_empty_process_list_means_no_build_is_running(self) -> None:
        notice = "INFORMACIÓN: no hay tareas que coincidan.".encode("cp850")
        completed = subprocess.CompletedProcess([], 0, stdout=notice, stderr=b"")
        with patch("measure_dev_loop.os.name", "nt"), patch(
            "measure_dev_loop.subprocess.run", return_value=completed
        ):
            self.assertEqual(list_build_processes(), [])

    def test_every_catalogued_edit_applies_to_the_current_sources(self) -> None:
        for name, entry in load_catalog().items():
            for patch_text in entry["variants"].values() if isinstance(entry, dict) else [entry]:
                with self.subTest(edit=name):
                    check = run_git_patch(ROOT, ["git", "apply", "--check"], patch_text)
                    self.assertEqual(check.returncode, 0, process_text(check.stderr))

    def test_dirty_worktrees_are_refused_without_an_edit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            initialize_repository(repository)
            (repository / "probe.txt").write_text("uncommitted\n", encoding="utf-8")

            with self.assertRaisesRegex(RuntimeError, "dirty worktree"):
                require_clean_worktree(repository, has_edit=False)


if __name__ == "__main__":
    unittest.main()
