#!/usr/bin/env python3
"""Verify that normal SDK consumers cannot import the fuzzing module."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
EXPECTED_DIAGNOSTIC = "could not find `fuzzing` in `flektor_sdk`"


class FuzzModuleVisibilityGate:
    def __init__(self, repository_root: Path = REPOSITORY_ROOT) -> None:
        self.repository_root = repository_root

    def manifest(self) -> str:
        sdk_path = json.dumps(str(self.repository_root / "sdk/rust"))
        return (
            '[package]\nname = "fuzz-module-visibility-check"\n'
            'version = "0.0.0"\nedition = "2024"\n\n'
            '[dependencies]\n'
            f'flektor-sdk = {{ path = {sdk_path}, default-features = false, '
            'features = ["protocol", "plugin-manager"] }\n'
        )

    @staticmethod
    def consumer_source() -> str:
        return (
            "use flektor_sdk::fuzzing::FuzzEntryPoints;\n\n"
            "fn main() {\n    let _ = FuzzEntryPoints::plugin_package(&[]);\n}\n"
        )

    def cargo_target_dir(self) -> Path:
        return Path(os.environ.get("CARGO_TARGET_DIR", self.repository_root / "target"))

    @staticmethod
    def is_expected_failure(return_code: int, output: str) -> bool:
        return return_code != 0 and EXPECTED_DIAGNOSTIC in output

    def check(self) -> bool:
        with tempfile.TemporaryDirectory(prefix="flektor-fuzz-visibility-") as temporary:
            consumer = Path(temporary)
            (consumer / "src").mkdir()
            (consumer / "Cargo.toml").write_text(self.manifest(), encoding="utf-8")
            (consumer / "src/main.rs").write_text(
                self.consumer_source(), encoding="utf-8"
            )
            result = subprocess.run(
                [
                    "cargo",
                    "check",
                    "--offline",
                    "--manifest-path",
                    str(consumer / "Cargo.toml"),
                    "--target-dir",
                    str(self.cargo_target_dir()),
                ],
                cwd=consumer,
                capture_output=True,
                text=True,
                check=False,
            )
        output = result.stdout + result.stderr
        if self.is_expected_failure(result.returncode, output):
            print("Fuzz module is absent from normal SDK builds.")
            return True
        print(output, end="")
        if result.returncode == 0:
            print("fuzz module visibility error: normal consumer imported the module")
        else:
            print("fuzz module visibility error: compilation failed for an unexpected reason")
        return False


def main() -> int:
    return 0 if FuzzModuleVisibilityGate().check() else 1


if __name__ == "__main__":
    raise SystemExit(main())
