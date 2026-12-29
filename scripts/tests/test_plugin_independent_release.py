#!/usr/bin/env python3
"""Rehearse the update of one provider against a registry in a temporary directory."""

import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_plugin_promotion  # noqa: E402
import publish_plugin_packages  # noqa: E402
import test_publish_plugin_packages  # noqa: E402
from publish_plugin_packages import PublicationError  # noqa: E402


class IndependentReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.public = self.root / "public"
        self.public.mkdir()
        self.fixture = test_publish_plugin_packages.PublishPluginPackagesTests
        self.catalog = self.fixture.catalog()
        other = json.loads(json.dumps(self.catalog["packages"][0]))
        other.update(packageId="flektor-other-provider", namespace="flektor.other")
        other.update(cargoPackage="flektor-other-provider", operators=["FLEKTOR.OTHER:RUN"])
        self.catalog["packages"].append(other)
        first = self.prepare("first", "rev-1", None, [])
        self.promote(first, "first")

    def prepare(self, name: str, revision: str, previous: Path | None, updated: list[str]) -> Path:
        """Build archives and an index as a publisher would; `updated` empty means every package."""
        work = self.root / name
        archives = work / "archives"
        archives.mkdir(parents=True)
        for entry in self.catalog["packages"]:
            if updated and entry["packageId"] not in updated:
                continue
            for variant in publish_plugin_packages.expanded_variants(self.catalog, entry):
                asset = f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
                (archives / asset).write_bytes(self.fixture.package_archive(entry, variant, revision))
        catalog = work / "catalog.json"
        catalog.write_text(json.dumps(self.catalog), encoding="utf-8")
        arguments = ["--catalog", str(catalog), "--output", str(work / "out")]
        arguments += ["--archives-dir", str(archives), "--source-revision", revision]
        arguments += ["--base-url", f"https://downloads.example.invalid/{name}"]
        if previous is not None:
            arguments += ["--previous-index", str(previous)]
        for package_id in updated:
            arguments += ["--update-package", package_id]
        publish_plugin_packages.main(arguments)
        return work / "out"

    def upload(self, name: str) -> None:
        for archive in (self.root / name / "archives").iterdir():
            shutil.copy(archive, self.public / archive.name)

    def check(self, publication: Path) -> str:
        current = self.public / "index.json"
        return check_plugin_promotion.check_promotion(
            publication, current if current.exists() else None, [self.public]
        )

    def promote(self, publication: Path, name: str) -> None:
        self.upload(name)
        self.assertEqual(self.check(publication), check_plugin_promotion.PROMOTE)
        shutil.copy(publication / "index.json", self.public / "index.json")

    def bump(self, version: str) -> None:
        self.catalog["packages"][0]["version"] = version

    def public_index(self) -> dict:
        return json.loads((self.public / "index.json").read_text(encoding="utf-8"))

    def test_one_provider_update_keeps_every_published_record(self) -> None:
        # Arrange
        before = self.public_index()
        archives_before = {path.name: path.read_bytes() for path in self.public.glob("*.tar.zst")}
        self.bump("1.0.1")

        # Act
        update = self.prepare("update", "rev-2", self.public / "index.json", ["flektor-test-provider"])
        self.promote(update, "update")
        after = self.public_index()

        # Assert
        self.assertEqual(after["sequence"], before["sequence"] + 1)
        self.assertEqual(after["packages"][: len(before["packages"])], before["packages"])
        self.assertEqual(
            [(entry["packageId"], entry["version"]) for entry in after["packages"]],
            [
                ("flektor-test-provider", "1.0.0"),
                ("flektor-other-provider", "1.0.0"),
                ("flektor-test-provider", "1.0.1"),
            ],
        )
        for name, content in archives_before.items():
            self.assertEqual((self.public / name).read_bytes(), content)

    def test_a_complete_release_keeps_the_earlier_versions_and_can_be_repeated(self) -> None:
        # Arrange
        before = self.public_index()
        for entry in self.catalog["packages"]:
            entry["version"] = "1.0.1"

        # Act
        release = self.prepare("release", "rev-2", self.public / "index.json", [])
        self.promote(release, "release")
        after = self.public_index()
        repeated = self.prepare("repeated", "rev-2", self.public / "index.json", [])

        # Assert
        identities = [(entry["packageId"], entry["version"]) for entry in after["packages"]]
        repeated_index = json.loads((repeated / "index.json").read_text(encoding="utf-8"))
        self.assertEqual(after["packages"][: len(before["packages"])], before["packages"])
        self.assertEqual([version for _, version in identities], ["1.0.0", "1.0.0", "1.0.1", "1.0.1"])
        self.assertEqual(
            [(entry["packageId"], entry["version"]) for entry in repeated_index["packages"]], identities
        )

    def test_a_published_version_and_an_unselected_change_are_refused(self) -> None:
        # Arrange
        current = self.public / "index.json"

        # Act and assert
        with self.assertRaisesRegex(PublicationError, "already published"):
            self.prepare("same", "rev-2", current, ["flektor-test-provider"])
        self.bump("1.0.1")
        with self.assertRaisesRegex(PublicationError, "was not selected"):
            self.prepare("other", "rev-2", current, ["flektor-other-provider"])
        with self.assertRaisesRegex(PublicationError, "absent from the catalog"):
            self.prepare("unknown", "rev-2", current, ["flektor-unknown"])

    def test_the_second_of_two_concurrent_writers_is_refused(self) -> None:
        # Arrange
        current = self.public / "index.json"
        self.bump("1.0.1")
        first = self.prepare("writer-a", "rev-2", current, ["flektor-test-provider"])
        self.bump("1.0.2")
        second = self.prepare("writer-b", "rev-3", current, ["flektor-test-provider"])
        self.promote(first, "writer-a")
        self.upload("writer-b")

        # Act and assert
        with self.assertRaisesRegex(PublicationError, "another index was published"):
            self.check(second)

    def test_an_interrupted_update_resumes_and_repeats_without_a_change(self) -> None:
        # Arrange
        before = self.public_index()
        self.bump("1.0.1")
        update = self.prepare("update", "rev-2", self.public / "index.json", ["flektor-test-provider"])

        # Act and assert
        with self.assertRaisesRegex(PublicationError, "not public yet"):
            self.check(update)
        self.assertEqual(self.public_index(), before)
        self.promote(update, "update")
        self.assertEqual(self.check(update), check_plugin_promotion.ALREADY_PUBLIC)

    def test_a_changed_public_archive_stops_the_promotion(self) -> None:
        # Arrange
        self.bump("1.0.1")
        update = self.prepare("update", "rev-2", self.public / "index.json", ["flektor-test-provider"])
        self.upload("update")
        unrelated = next(self.public.glob("flektor-other-provider-*.tar.zst"))
        unrelated.write_bytes(unrelated.read_bytes()[:-1] + b"\0\0")

        # Act and assert
        with self.assertRaisesRegex(PublicationError, "differs from the index"):
            self.check(update)


if __name__ == "__main__":
    unittest.main()
