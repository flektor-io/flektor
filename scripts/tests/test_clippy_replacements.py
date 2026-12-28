from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class ClippyReplacementTests(unittest.TestCase):
    def run_clippy(self, source_text: str, lint: str) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory(prefix="flektor-clippy-replacement-") as temporary_root:
            temporary_path = Path(temporary_root)
            source = temporary_path / "probe.rs"
            source.write_text(source_text, encoding="utf-8")
            environment = os.environ.copy()
            environment["CLIPPY_CONF_DIR"] = str(ROOT)
            return subprocess.run(
                [
                    "clippy-driver",
                    "--edition=2021",
                    "--crate-type=lib",
                    "--emit=metadata",
                    "--out-dir",
                    str(temporary_path),
                    str(source),
                    "-D",
                    lint,
                ],
                cwd=ROOT,
                env=environment,
                capture_output=True,
                text=True,
                check=False,
            )

    def test_absolute_paths_rejects_an_injected_fully_qualified_type(self) -> None:
        result = self.run_clippy(
            "pub fn value() -> std::string::String { std::string::String::new() }\n",
            "clippy::absolute_paths",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("consider bringing this path into scope", result.stderr)

    def test_stable_suite_lints_benchmark_targets_for_absolute_paths(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        self.assertIn('run_step "benchmark Clippy absolute-path lint"', source)
        self.assertIn("cargo clippy -p flektor-app-benchmarks", source)
        self.assertIn("-- -D clippy::absolute_paths", source)

    def test_disallowed_methods_rejects_an_injected_environment_read(self) -> None:
        result = self.run_clippy(
            'pub fn read() { let _ = std::env::var("FLEKTOR_PROBE"); }\n',
            "clippy::disallowed_methods",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("use of a disallowed method `std::env::var`", result.stderr)

    def test_disallowed_types_rejects_an_injected_blocking_thread_handle(self) -> None:
        result = self.run_clippy(
            "pub fn handle() -> std::thread::JoinHandle<()> { loop {} }\n",
            "clippy::disallowed_types",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("use of a disallowed type `std::thread::JoinHandle`", result.stderr)

    def test_undocumented_unsafe_blocks_rejects_an_injected_block(self) -> None:
        result = self.run_clippy(
            "pub fn read() { unsafe { std::ptr::read_volatile(std::ptr::null::<u8>()); } }\n",
            "clippy::undocumented_unsafe_blocks",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsafe block missing a safety comment", result.stderr)


if __name__ == "__main__":
    unittest.main()
