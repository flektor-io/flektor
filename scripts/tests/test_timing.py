from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from timing_summary import TimingSummary

INTERNAL = Path(__file__).resolve().parents[1] / "internal"


class TimingScriptTests(unittest.TestCase):
    def run_steps(self, timings: Path, script: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["sh", "-c", f'. "{INTERNAL}/timing.sh"\n{script}'],
            env={"PATH": "/usr/bin:/bin", "FLEKTOR_TIMINGS_FILE": str(timings)},
            capture_output=True,
            text=True,
            check=False,
        )

    def test_timing_script_writes_one_json_line_per_step(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            timings = Path(directory) / "nested" / "timings.json"

            # Act
            result = self.run_steps(
                timings,
                'run_step "first step" true\nrun_step "quoted \\"step\\"" false || true',
            )
            lines = timings.read_text(encoding="utf-8").splitlines()

        # Assert
        self.assertEqual(result.returncode, 0, result.stderr)
        records = [json.loads(line) for line in lines]
        self.assertEqual([record["step"] for record in records], ["first step", 'quoted "step"'])
        self.assertEqual([record["status"] for record in records], ["passed", "failed"])
        self.assertTrue(all(isinstance(record["seconds"], int) for record in records))

    def test_a_failed_step_keeps_its_exit_status(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            timings = Path(directory) / "timings.json"

            # Act
            result = self.run_steps(timings, 'run_step "failing" sh -c "exit 7"')

        # Assert
        self.assertEqual(result.returncode, 7)

    def test_an_empty_timings_path_disables_recording(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            probe = Path(directory) / "never-written.json"
            environment = {"PATH": "/usr/bin:/bin", "FLEKTOR_TIMINGS_FILE": ""}

            # Act
            result = subprocess.run(
                ["sh", "-c", f'. "{INTERNAL}/timing.sh"\nrun_step "silent" true'],
                env=environment,
                capture_output=True,
                text=True,
                check=False,
                cwd=directory,
            )

        # Assert
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(probe.exists())
        self.assertFalse((Path(directory) / "target").exists())


class TimingSummaryTests(unittest.TestCase):
    def test_summary_renders_a_table_with_the_total(self) -> None:
        # Arrange
        summary = TimingSummary(
            [
                {"step": "fmt", "status": "passed", "seconds": 3},
                {"step": "tests", "status": "failed", "seconds": 120},
            ]
        )

        # Act
        markdown = summary.markdown("Stable validation")

        # Assert
        self.assertIn("### Stable validation", markdown)
        self.assertIn("| tests | failed | 120 s |", markdown)
        self.assertIn("| **total** | | 123 s |", markdown)
        self.assertEqual(summary.slowest()["step"], "tests")

    def test_malformed_timing_lines_are_rejected_with_their_location(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "timings.json"
            path.write_text('{"step": "ok", "status": "passed", "seconds": 1}\n{"step": "x"}\n')

            # Act
            with self.assertRaises(ValueError) as context:
                TimingSummary.read(path)

        # Assert
        self.assertIn(":2 is missing", str(context.exception))


if __name__ == "__main__":
    unittest.main()
