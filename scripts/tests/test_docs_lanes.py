from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class DocumentationLaneTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="flektor docs lanes ")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        scripts = self.root / "scripts"
        internal = scripts / "internal"
        internal.mkdir(parents=True)
        for source, destination in (
            (ROOT / "scripts/check.sh", scripts / "check.sh"),
            (ROOT / "scripts/internal/timing.sh", internal / "timing.sh"),
        ):
            destination.write_text(source.read_text(encoding="utf-8"), encoding="utf-8", newline="\n")
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        fake_python = bin_dir / "python3"
        fake_python.write_text(
            '#!/bin/sh\n'
            'name=${1##*/}\n'
            'printf "%s" "$name" >> "$FLEKTOR_DOC_LOG"\n'
            'shift\n'
            'for argument do printf " <%s>" "$argument" >> "$FLEKTOR_DOC_LOG"; done\n'
            'printf "\\n" >> "$FLEKTOR_DOC_LOG"\n'
            '[ "$name" != "${FLEKTOR_DOC_FAIL:-}" ]\n',
            encoding="utf-8",
            newline="\n",
        )
        fake_python.chmod(0o755)
        self.log = self.root / "calls.log"
        self.environment = os.environ.copy()
        self.environment.update({
            "PATH": str(bin_dir) + os.pathsep + self.environment.get("PATH", ""),
            "FLEKTOR_DOC_LOG": str(self.log),
            "FLEKTOR_TIMINGS_FILE": "",
        })
        windows_bash = Path(os.environ.get("ProgramFiles", "C:/Program Files")) / "Git/bin/bash.exe"
        self.bash = str(windows_bash) if os.name == "nt" and windows_bash.is_file() else shutil.which("bash")
        if self.bash is None:
            self.skipTest("bash is unavailable")

    def run_lane(self, lane: str, *arguments: str, fail: str = "") -> subprocess.CompletedProcess[str]:
        environment = self.environment | {"FLEKTOR_DOC_FAIL": fail}
        return subprocess.run(
            [self.bash, str(self.root / "scripts/check.sh"), lane, *arguments],
            cwd=self.root,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )

    def calls(self) -> list[str]:
        return self.log.read_text(encoding="utf-8").splitlines()

    def test_aggregate_runs_all_steps_and_forwards_paths_only_to_links(self) -> None:
        result = self.run_lane("docs", "--paths", "docs/path with spaces.md")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), [
            "check_doc_language.py",
            "check_doc_links.py <--paths> <docs/path with spaces.md>",
            "verify_rust_doc_snippets.py",
        ])

    def test_link_failure_stops_aggregate_before_snippets(self) -> None:
        result = self.run_lane("docs", fail="check_doc_links.py")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.calls(), ["check_doc_language.py", "check_doc_links.py"])

    def test_prose_lane_skips_snippets_and_reports_partial_scope(self) -> None:
        result = self.run_lane("docs-prose")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Rust snippets are not checked", result.stdout)
        self.assertEqual(self.calls(), ["check_doc_language.py", "check_doc_links.py"])

    def test_partial_lanes_report_scope_and_propagate_failure(self) -> None:
        result = self.run_lane("docs-snippets", fail="verify_rust_doc_snippets.py")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("language and links are not checked", result.stdout)
        self.assertEqual(self.calls(), ["verify_rust_doc_snippets.py"])

    def test_snippet_lane_rejects_unsupported_path_filter(self) -> None:
        result = self.run_lane("docs-snippets", "--paths", "docs/example.md")
        self.assertEqual(result.returncode, 2)
        self.assertFalse(self.log.exists())
