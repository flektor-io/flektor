from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from rust_toolchain import (
    configure_rust_toolchain,
    pinned_rust_toolchain,
    select_rust_toolchain,
)


class RustToolchainSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        (self.root / "rust-toolchain.toml").write_text(
            '[toolchain]\nchannel = "1.100.1"\nprofile = "minimal"\n',
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_reads_the_repository_pinned_channel(self) -> None:
        self.assertEqual(pinned_rust_toolchain(self.root), "1.100.1")

    def test_explicit_and_environment_toolchains_override_the_repository_pin(self) -> None:
        self.assertEqual(
            select_rust_toolchain(self.root, "1.95.0", {"RUSTUP_TOOLCHAIN": "stable"}),
            "1.95.0",
        )
        self.assertEqual(
            select_rust_toolchain(self.root, environment={"RUSTUP_TOOLCHAIN": "1.95.0"}),
            "1.95.0",
        )
        self.assertEqual(select_rust_toolchain(self.root, environment={}), "1.100.1")

    @patch("rust_toolchain.subprocess.run")
    @patch("rust_toolchain.shutil.which", return_value="/usr/bin/rustup")
    def test_configure_pins_every_proxy_to_the_selected_toolchain(self, _which, run) -> None:
        run.side_effect = [
            SimpleNamespace(returncode=0, stdout="rustc 1.95.0\nhost: test", stderr=""),
            SimpleNamespace(returncode=0, stdout="cargo 1.95.0", stderr=""),
        ]
        environment = {"PATH": "/usr/bin"}

        selected = configure_rust_toolchain(self.root, "1.95.0", environment)

        self.assertEqual(selected, "1.95.0")
        self.assertEqual(environment["RUSTUP_TOOLCHAIN"], "1.95.0")
        self.assertEqual(
            [call.args[0] for call in run.call_args_list],
            [
                ["/usr/bin/rustup", "run", "1.95.0", "rustc", "-vV"],
                ["/usr/bin/rustup", "run", "1.95.0", "cargo", "--version"],
            ],
        )

    @patch("rust_toolchain.subprocess.run")
    @patch("rust_toolchain.shutil.which", return_value="/usr/bin/rustup")
    def test_missing_requested_toolchain_fails_without_fallback(self, _which, run) -> None:
        run.return_value = SimpleNamespace(
            returncode=1, stdout="", stderr="toolchain 'missing' is not installed"
        )
        environment = {"PATH": "/usr/bin"}

        with self.assertRaisesRegex(RuntimeError, "requested Rust toolchain 'missing' is unavailable"):
            configure_rust_toolchain(self.root, "missing", environment)

        self.assertNotIn("RUSTUP_TOOLCHAIN", environment)
        run.assert_called_once_with(
            ["/usr/bin/rustup", "run", "missing", "rustc", "-vV"],
            check=False,
            capture_output=True,
            text=True,
        )


if __name__ == "__main__":
    unittest.main()
