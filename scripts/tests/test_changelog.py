from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from changelog import CHANGELOG_HEADER, ChangelogBuilder
from commit_history import VersionTagCatalog


class ChangelogBuilderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        subprocess.run(["git", "init", "-q", "--initial-branch=main"], cwd=self.root, check=True)
        self._git("config", "user.name", "Release Author")
        self._git("config", "user.email", "release@example.com")
        initial_changelog = f"{CHANGELOG_HEADER}\n"
        (self.root / "CHANGELOG.md").write_text(initial_changelog, encoding="utf-8")
        self._commit("Initial commit", {"CHANGELOG.md": initial_changelog})
        self.builder = ChangelogBuilder(self.root)

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _git(self, *arguments: str) -> str:
        result = subprocess.run(
            ["git", *arguments],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def _commit(self, message: str, files: dict[str, str]) -> str:
        for relative_path, contents in files.items():
            path = self.root / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(contents, encoding="utf-8")
            self._git("add", relative_path)
        self._git("commit", "-m", message)
        return self._git("rev-parse", "HEAD")

    def test_changelog_groups_commits_by_version_type_and_scope_with_breaking_section(self) -> None:
        # Arrange
        self._commit("feat(runtime): preserve activation ordering", {"runtime.txt": "feature\n"})
        self._commit(
            "feat(sdk)!: remove legacy session\n\nBREAKING CHANGE: callers use Flektor.",
            {"api.txt": "breaking\n"},
        )
        self._commit("fix(storage): retain committed receipts", {"storage.txt": "fix\n"})

        # Act
        rendered = self.builder.render("2.0.0", self.builder.commits("HEAD"))
        pending = self.builder.unreleased()

        # Assert
        self.assertLess(rendered.index("### Breaking changes"), rendered.index("### Features"))
        self.assertLess(rendered.index("### Features"), rendered.index("### Fixes"))
        self.assertIn("**feat(sdk):** remove legacy session", rendered)
        self.assertIn("remove legacy session", rendered)
        self.assertIn("**fix(storage):** retain committed receipts", rendered)
        self.assertIn("## Unreleased", pending)
        self.assertIn("preserve activation ordering", pending)

    def test_release_rejects_invalid_duplicate_and_older_versions(self) -> None:
        # Arrange
        self._commit("feat(runtime): preserve activation ordering", {"runtime.txt": "feature\n"})
        self.builder.release("2.0.0")
        self._commit("chore(release): publish 2.0.0", {"release.txt": "release\n"})
        self._git("tag", "v2.0.0")

        # Act
        invalid = self.builder.release("release")
        duplicate = self.builder.release("2.0.0")
        older = self.builder.release("1.9.0")

        # Assert
        self.assertIn("release version must use X.Y.Z", invalid[0])
        self.assertIn("already contains version", duplicate[0])
        self.assertIn("must be newer", older[0])

    def test_release_tag_order_handles_numeric_prerelease_identifiers(self) -> None:
        # Arrange
        release_candidate = VersionTagCatalog.parse("v2.0.0-rc.2")
        later_candidate = VersionTagCatalog.parse("v2.0.0-rc.10")
        stable = VersionTagCatalog.parse("v2.0.0")

        # Act
        ordered = release_candidate < later_candidate < stable

        # Assert
        self.assertTrue(ordered)

    def test_changelog_check_fails_when_the_file_is_stale(self) -> None:
        # Arrange
        self._commit("feat(runtime): preserve activation ordering", {"runtime.txt": "feature\n"})
        self.builder.release("2.0.0")
        self._commit("chore(release): publish 2.0.0", {"release.txt": "release\n"})
        self._git("tag", "v2.0.0")

        # Act
        clean_errors = self.builder.check("v2.0.0")
        changelog = self.root / "CHANGELOG.md"
        stale_contents = changelog.read_text(encoding="utf-8").replace("preserve", "drop")
        changelog.write_text(stale_contents, encoding="utf-8")
        stale_errors = self.builder.check("v2.0.0")
        changelog.write_text(f"{CHANGELOG_HEADER}\n", encoding="utf-8")
        missing_section_errors = self.builder.check("v2.0.0")

        # Assert
        self.assertEqual(clean_errors, [])
        self.assertTrue(any("differs from generated" in error for error in stale_errors))
        self.assertTrue(any("sections must match" in error for error in missing_section_errors))

    def test_release_notes_include_breaking_commit_without_legacy_guide_requirements(self) -> None:
        # Arrange
        self._commit("feat(api)!: remove legacy session", {"api.txt": "breaking\n"})

        # Act
        errors = self.builder.release("2.0.0")

        # Assert
        self.assertEqual(errors, [])
        self.assertIn("remove legacy session", (self.root / "CHANGELOG.md").read_text(encoding="utf-8"))

    def test_initial_release_candidate_is_verified_and_can_be_refreshed(self) -> None:
        # Arrange
        self._commit("feat(runtime): preserve activation ordering", {"runtime.txt": "feature\n"})
        self.assertEqual(self.builder.release("0.1.0"), [])
        candidate = (self.root / "CHANGELOG.md").read_text(encoding="utf-8")
        self._commit("chore(release): prepare 0.1.0", {"CHANGELOG.md": candidate})

        # Act
        committed_candidate_errors = self.builder.check()
        self._commit("fix(storage): retain committed receipts", {"storage.txt": "fix\n"})
        unchanged_candidate_errors = self.builder.check()
        refresh_errors = self.builder.release("0.1.0")
        refreshed = (self.root / "CHANGELOG.md").read_text(encoding="utf-8")

        # Assert
        self.assertEqual(committed_candidate_errors, [])
        self.assertEqual(unchanged_candidate_errors, [])
        self.assertEqual(refresh_errors, [])
        self.assertIn("retain committed receipts", refreshed)
        self.assertTrue(refreshed.endswith("\n"))
        self.assertFalse(refreshed.endswith("\n\n"))
        self.assertIn("Native Host runtime artifacts target", refreshed)
        self.assertIn("Durable workflow persistence is supported with PostgreSQL", refreshed)
        self.assertIn("no latency, throughput, capacity", refreshed)

    def test_squashed_first_release_uses_pinned_history_and_post_snapshot_commits(self) -> None:
        # Arrange
        initial = self._git("rev-parse", "HEAD")
        self._commit("feat(storage): retain imported receipts", {"storage.txt": "storage\n"})
        self._commit("fix(runtime): preserve replay order", {"runtime.txt": "runtime\n"})
        self._git("tag", "baseline/changelog-v0.1.0")
        self._git("checkout", "--detach", initial)
        self._commit(
            "chore(release): prepare Flektor v0.1.0 snapshot",
            {"CHANGELOG.md": f"{CHANGELOG_HEADER}\n", "snapshot.txt": "snapshot\n"},
        )
        self._commit("feat(runtime): resume durable workflows", {"resume.txt": "resume\n"})

        # Act
        release_errors = self.builder.release("0.1.0")
        candidate = (self.root / "CHANGELOG.md").read_text(encoding="utf-8")
        candidate_errors = self.builder.check()
        self._commit("chore(release): prepare 0.1.0", {"CHANGELOG.md": candidate})
        self._git("tag", "v0.1.0")
        tagged_errors = self.builder.check("v0.1.0")

        # Assert
        self.assertEqual(release_errors, [])
        self.assertIn("retain imported receipts", candidate)
        self.assertIn("preserve replay order", candidate)
        self.assertIn("resume durable workflows", candidate)
        self.assertEqual(candidate_errors, [])
        self.assertEqual(tagged_errors, [])

    def test_changelog_check_allows_only_the_initial_candidate_before_the_first_tag(self) -> None:
        # Arrange
        clean_errors = self.builder.check()
        (self.root / "CHANGELOG.md").write_text(
            f"{CHANGELOG_HEADER}\n\n## Unreleased\n", encoding="utf-8"
        )

        # Act
        stale_errors = self.builder.check()

        # Assert
        self.assertEqual(clean_errors, [])
        self.assertTrue(any("initial 0.1.0 release candidate" in error for error in stale_errors))

    def test_changelog_header_sync_preserves_release_sections(self) -> None:
        # Arrange
        self._commit("feat(runtime): preserve ordered replay", {"runtime.txt": "feature\n"})
        self.assertEqual(self.builder.release("2.0.0"), [])
        self._commit("chore(release): publish 2.0.0", {"release.txt": "release\n"})
        self._git("tag", "v2.0.0")
        changelog = self.root / "CHANGELOG.md"
        release_section = "\n\n".join(self.builder._sections())
        changelog.write_text(f"# Changelog\n\n{release_section}\n", encoding="utf-8")

        # Act
        self.builder.sync_header()
        contents = changelog.read_text(encoding="utf-8")
        errors = self.builder._check_existing_sections()

        # Assert
        self.assertTrue(contents.startswith(CHANGELOG_HEADER))
        self.assertIn("verified against version tags", contents)
        self.assertIn("preserve ordered replay", contents)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
