#!/usr/bin/env python3

from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
REMOTE_SDK_READMES = (
    ROOT / "sdk" / "rust" / "src" / "README.md",
    ROOT / "sdk" / "typescript" / "packages" / "sdk" / "README.md",
)


class PackagedSdkReadmeTests(unittest.TestCase):
    def test_published_sdk_readmes_document_local_and_remote_boundaries(self) -> None:
        # Arrange
        required = {
            "sdk/rust/src/README.md": ("Flektor::create", "Flektor::connect", "managed or remote"),
            "sdk/typescript/packages/sdk/README.md": (
                "Flektor.create", "Flektor.connect", "single normative durable runtime"
            ),
        }
        missing: list[str] = []

        # Act
        for path in REMOTE_SDK_READMES:
            text = path.read_text(encoding="utf-8")
            for phrase in required[path.relative_to(ROOT).as_posix()]:
                if phrase not in text:
                    missing.append(f"{path.relative_to(ROOT)}: {phrase}")

        # Assert
        self.assertEqual(missing, [])

    def test_published_readmes_describe_the_rust_runtime_owner(
        self,
    ) -> None:
        # Arrange
        rust = (ROOT / "sdk" / "rust" / "src" / "README.md").read_text(encoding="utf-8")
        typescript = (ROOT / "sdk" / "typescript" / "packages" / "sdk" / "README.md").read_text(
            encoding="utf-8"
        )

        # Act
        has_runtime_owner = "engine" in rust and "Rust remains the single normative durable runtime" in typescript

        # Assert
        self.assertTrue(has_runtime_owner)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
