from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
import zipfile
import tarfile
from pathlib import Path

from package_cli import CliPackager, CliPackagingError


ROOT = Path(__file__).resolve().parents[2]
TARGETS = json.loads((ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))["targets"]
RELEASE_TARGETS = [target for target in TARGETS if target.get("release", True)]


class CliPackagerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="flektor-cli-package-test-")
        self.root = Path(self.temporary.name)
        self.builds = self.root / "builds"
        self.notices = self.root / "notices"
        self.output = self.root / "output"
        for target in RELEASE_TARGETS:
            triple = target["triple"]
            suffix = ".exe" if triple.endswith("-msvc") else ""
            binary = self.builds / triple / f"flektorctl{suffix}"
            binary.parent.mkdir(parents=True, exist_ok=True)
            binary.write_bytes(f"binary:{triple}".encode())
            notice = self.notices / triple / "THIRD-PARTY-NOTICES.txt"
            notice.parent.mkdir(parents=True, exist_ok=True)
            notice.write_text(f"notices:{triple}\n", encoding="utf-8")

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_packages_every_release_target_with_notices_and_digests(self) -> None:
        # Arrange
        packager = CliPackager(self.builds, self.notices, self.output)

        # Act
        manifest = packager.package()

        # Assert
        self.assertEqual(
            {entry["target"] for entry in manifest["entries"]},
            {target["triple"] for target in RELEASE_TARGETS},
        )
        for entry in manifest["entries"]:
            archive = self.output / entry["asset"]
            self.assertEqual(entry["bytes"], archive.stat().st_size)
            self.assertEqual(entry["sha256"], hashlib.sha256(archive.read_bytes()).hexdigest())
            if archive.suffix == ".zip":
                with zipfile.ZipFile(archive) as source:
                    self.assertEqual(
                        set(source.namelist()),
                        {"flektorctl.exe", "LICENSE", "THIRD-PARTY-NOTICES.txt"},
                    )
            else:
                with tarfile.open(archive, "r:gz") as source:
                    self.assertEqual(
                        set(source.getnames()),
                        {"flektorctl", "LICENSE", "THIRD-PARTY-NOTICES.txt"},
                    )
        self.assertEqual(
            json.loads((self.output / "flektorctl-manifest.json").read_text(encoding="utf-8")),
            manifest,
        )

    def test_rejects_missing_target_binary(self) -> None:
        # Arrange
        first_target = RELEASE_TARGETS[0]["triple"]
        suffix = ".exe" if first_target.endswith("-msvc") else ""
        (self.builds / first_target / f"flektorctl{suffix}").unlink()
        packager = CliPackager(self.builds, self.notices, self.output)

        # Act
        with self.assertRaisesRegex(CliPackagingError, "missing or empty flektorctl"):
            packager.package()

        # Assert
        self.assertFalse((self.output / "flektorctl-manifest.json").exists())

    def test_rejects_unexpected_target_build(self) -> None:
        # Arrange
        extra = self.builds / "unexpected-target"
        extra.mkdir()
        packager = CliPackager(self.builds, self.notices, self.output)

        # Act
        with self.assertRaisesRegex(CliPackagingError, "target build inventory mismatch"):
            packager.package()

        # Assert
        self.assertTrue(extra.is_dir())


if __name__ == "__main__":
    unittest.main()
