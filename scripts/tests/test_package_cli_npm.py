from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import package_cli_npm  # noqa: E402
from check_first_release_scope import cli_manifests  # noqa: E402


@unittest.skipUnless(shutil.which("npm") and shutil.which("node"), "npm and node are required")
class PackageCliNpmTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.targets = package_cli_npm.release_targets()
        for _, triple in self.targets:
            binary = "flektorctl.exe" if triple.endswith("-msvc") else "flektorctl"
            build = self.base / "builds" / triple
            build.mkdir(parents=True)
            (build / binary).write_text('#!/bin/sh\necho "$@"\nexit 7\n', encoding="utf-8")
            notices = self.base / "notices" / triple
            notices.mkdir(parents=True)
            (notices / "THIRD-PARTY-NOTICES.txt").write_text("notices\n", encoding="utf-8")

    def package(self) -> list[Path]:
        return package_cli_npm.package(
            self.base / "builds", self.base / "notices", self.base / "out", self.targets
        )

    def test_every_release_manifest_is_packed_with_an_executable_binary(self) -> None:
        archives = self.package()

        self.assertEqual(len(archives), len(cli_manifests(ROOT)))
        for archive in archives:
            with tarfile.open(archive, "r:gz") as contents:
                binaries = [item for item in contents.getmembers() if item.name.startswith("package/bin/")]
                self.assertEqual(len(binaries), 1, archive.name)
                self.assertTrue(binaries[0].mode & 0o111, archive.name)

    def test_every_package_carries_the_license_and_the_third_party_notices(self) -> None:
        archives = self.package()

        for archive in archives:
            with tarfile.open(archive, "r:gz") as contents:
                names = set(contents.getnames())
            self.assertTrue(
                {"package/LICENSE", "package/THIRD-PARTY-NOTICES.txt"} <= names, archive.name
            )

    def test_a_missing_target_build_fails(self) -> None:
        shutil.rmtree(self.base / "builds" / self.targets[0][1])

        with self.assertRaisesRegex(package_cli_npm.CliNpmError, "missing or empty"):
            self.package()

    @unittest.skipIf(sys.platform == "win32", "the fake binary is a shell script")
    def test_the_launcher_passes_arguments_and_the_exit_code_through(self) -> None:
        modules = self.base / "node_modules/@flektor-io"
        for archive in self.package():
            unpacked = self.base / "unpacked" / archive.stem
            with tarfile.open(archive, "r:gz") as contents:
                contents.extractall(unpacked, filter="data")
            name = json.loads((unpacked / "package/package.json").read_text(encoding="utf-8"))["name"]
            shutil.copytree(unpacked / "package", modules / name.split("/")[1])

        result = subprocess.run(
            ["node", str(modules / "cli/bin/flektorctl.js"), "status", "--json"],
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual((result.returncode, result.stdout), (7, "status --json\n"))


if __name__ == "__main__":
    unittest.main()
