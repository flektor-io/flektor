#!/usr/bin/env python3
"""Generate and verify the published changelog from Conventional Commits."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

from commit_history import CommitHistory, CommitParser, ParsedCommit, VersionTagCatalog


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CHANGELOG_PATH = Path("CHANGELOG.md")
CHANGELOG_HEADER = (
    "# Changelog\n\n"
    "Release notes are generated from Conventional Commits. Published sections are verified "
    "against version tags; the untagged 0.1.0 section is a release candidate."
)
FIRST_RELEASE_VERSION = "0.1.0"
FIRST_RELEASE_HISTORY_TAG = "baseline/changelog-v0.1.0"
SQUASHED_HISTORY_COMMIT_SUBJECT = "chore(release): prepare Flektor v0.1.0 snapshot"


def first_release_targets() -> list[str]:
    inventory = REPOSITORY_ROOT / "sdk/metadata/inventory/native-host-support.json"
    support = json.loads(inventory.read_text(encoding="utf-8"))
    return sorted(item["triple"] for item in support["targets"] if item.get("release", True))


VERSION = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:[-.][0-9A-Za-z.-]+)?$")
SECTION = re.compile(r"^## (?P<title>[^\n]+)\s*$", re.MULTILINE)
TYPE_ORDER = ("feat", "fix", "perf", "refactor", "docs", "build", "ci", "test", "chore")
TYPE_TITLES = {
    "feat": "Features",
    "fix": "Fixes",
    "perf": "Performance",
    "refactor": "Refactoring",
    "docs": "Documentation",
    "build": "Build",
    "ci": "CI",
    "test": "Tests",
    "chore": "Maintenance",
}


class ChangelogBuilder:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root
        self.path = root / CHANGELOG_PATH
        self.history = CommitHistory(root)
        self.tags = VersionTagCatalog(self.history)

    def commits(self, revision_range: str) -> list[ParsedCommit]:
        parsed = [CommitParser.parse(commit) for commit in self.history.commits(revision_range)]
        return [commit for commit in parsed if commit is not None]

    def render(self, version: str, commits: list[ParsedCommit]) -> str:
        lines = [f"## {version}"]
        breaking_commits = [commit for commit in commits if commit.breaking]
        if breaking_commits:
            lines.extend(("", "### Breaking changes", ""))
            lines.extend(self._breaking_entry(commit) for commit in breaking_commits)
        for commit_type in TYPE_ORDER:
            typed = [commit for commit in commits if commit.type == commit_type]
            if not typed:
                continue
            lines.extend(("", f"### {TYPE_TITLES[commit_type]}", ""))
            lines.extend(self._entry(commit) for commit in self._ordered(typed))
        if version == FIRST_RELEASE_VERSION:
            targets = ", ".join(f"`{target}`" for target in first_release_targets())
            lines.extend(
                (
                    "",
                    "### Support",
                    "",
                    f"- Native Host runtime artifacts target {targets}.",
                    "- Durable workflow persistence is supported with PostgreSQL.",
                    "- Flektor makes no latency, throughput, capacity, or service-level commitment.",
                )
            )
        if len(lines) == 1:
            lines.extend(("", "No conventional commits in this release."))
        return "\n".join(lines).rstrip() + "\n"

    def unreleased(self) -> str:
        commits = self.commits(self.tags.range_since_latest())
        return self.render("Unreleased", commits)

    def release(self, version: str) -> list[str]:
        if not VERSION.fullmatch(version):
            return ["release version must use X.Y.Z or X.Y.Z-prerelease format"]
        sections = self._sections()
        existing = next(
            (section for section in sections if self._section_version(section) == version),
            None,
        )
        refresh_candidate = (
            not self.tags.tags()
            and version == FIRST_RELEASE_VERSION
            and existing is not None
            and len(sections) == 1
        )
        if existing is not None and not refresh_candidate:
            return [f"CHANGELOG.md already contains version {version}"]
        latest = self.tags.tags()
        if latest and self.tags.parse(f"v{version}") <= self.tags.parse(latest[-1]):
            return [f"release version {version} must be newer than {latest[-1]}"]
        if not refresh_candidate:
            errors = self._check_existing_sections()
            if errors:
                return errors
        revision_range = self.tags.range_since_latest()
        commits = (
            self._first_release_commits("HEAD")
            if version == FIRST_RELEASE_VERSION and not latest
            else self.commits(revision_range)
        )
        section = self.render(version, commits)
        contents = self.path.read_text(encoding="utf-8")
        existing_sections = "\n\n".join(
            candidate
            for candidate in self._sections(contents)
            if self._section_version(candidate) != version
        )
        updated = f"{CHANGELOG_HEADER}\n\n{section}"
        if existing_sections:
            updated += f"\n\n{existing_sections}"
        updated = updated.rstrip() + "\n"
        self.path.write_text(updated, encoding="utf-8")
        return []

    def sync_header(self) -> None:
        contents = self.path.read_text(encoding="utf-8")
        sections = "\n\n".join(self._sections(contents))
        updated = CHANGELOG_HEADER + (f"\n\n{sections}" if sections else "") + "\n"
        self.path.write_text(updated, encoding="utf-8")

    def section(self, version: str) -> str | None:
        for section in self._sections():
            if self._section_version(section) == version:
                return section
        return None

    def check(self, release_tag: str | None = None) -> list[str]:
        errors = self._check_existing_sections()
        if errors:
            return errors
        if release_tag is not None:
            normalized = self._normalize_tag(release_tag)
            section_versions = {self._section_version(section) for section in self._sections()}
            if normalized not in section_versions:
                return [f"CHANGELOG.md has no published section for tag {release_tag}"]
        return []

    def _check_existing_sections(self) -> list[str]:
        contents = self.path.read_text(encoding="utf-8")
        if not contents.startswith(f"{CHANGELOG_HEADER}\n"):
            return ["CHANGELOG.md header does not match the generated header"]
        tags = self.tags.tags()
        sections = self._sections(contents)
        expected_versions = [self._normalize_tag(tag) for tag in tags]
        actual_versions = [self._section_version(section) for section in sections]
        if not tags:
            if not sections:
                return [] if contents.strip() == CHANGELOG_HEADER else [
                    "CHANGELOG.md must contain only its header until the first release tag"
                ]
            if actual_versions != [FIRST_RELEASE_VERSION]:
                return [
                    "CHANGELOG.md may contain only the initial 0.1.0 release candidate before its tag"
                ]
            if self._squashed_history_commit("HEAD") is not None:
                commits = self._first_release_commits("HEAD")
            else:
                revision_range = self._release_candidate_range()
                commits = self.commits(revision_range)
            expected = self.render(FIRST_RELEASE_VERSION, commits).strip()
            return [] if sections[0].strip() == expected else [
                "CHANGELOG.md 0.1.0 candidate differs from its generated commit history"
            ]
        if actual_versions != list(reversed(expected_versions)):
            return [
                "CHANGELOG.md sections must match published version tags in newest-first order"
            ]
        for index, tag in enumerate(tags):
            version = self._normalize_tag(tag)
            if (
                version == FIRST_RELEASE_VERSION
                and self._squashed_history_commit(tag) is not None
            ):
                commits = self._first_release_commits(tag)
            else:
                range_for_tag = self.tags.range_for_tag(tag)
                commits = self.commits(range_for_tag)
            expected = self.render(version, commits).strip()
            actual = sections[len(tags) - index - 1].strip()
            if actual != expected:
                return [f"CHANGELOG.md section for {tag} differs from generated commit history"]
        return []

    def _release_candidate_range(self) -> str:
        status = subprocess.run(
            ["git", "status", "--porcelain", "--", CHANGELOG_PATH.as_posix()],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        if status:
            return self.tags.range_since_latest()
        result = subprocess.run(
            ["git", "log", "-1", "--format=%H", "--", CHANGELOG_PATH.as_posix()],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        changelog_commit = result.stdout.strip()
        if not changelog_commit:
            return self.tags.range_since_latest()
        parents = self.history.commits(changelog_commit)
        commit = next((item for item in parents if item.sha == changelog_commit), None)
        if commit is None or not commit.parents:
            return changelog_commit
        return commit.parents[0]

    def _squashed_history_commit(self, head: str) -> str | None:
        commits = self.history.commits(head)
        matches = [
            commit
            for commit in commits
            if commit.subject == SQUASHED_HISTORY_COMMIT_SUBJECT
        ]
        return matches[-1].sha if matches else None

    def _first_release_commits(self, head: str) -> list[ParsedCommit]:
        snapshot = self._squashed_history_commit(head)
        if snapshot is None:
            return self.commits(self.tags.range_since_latest(head))

        try:
            historical = self.history.commits(FIRST_RELEASE_HISTORY_TAG)
        except subprocess.CalledProcessError as error:
            raise ValueError(
                "squashed first-release history requires tag "
                f"{FIRST_RELEASE_HISTORY_TAG}"
            ) from error

        after_snapshot = self.history.commits(f"{snapshot}..{head}")
        changelog_commit = self._last_changelog_commit(head)
        changelog_commits = {
            commit.sha: commit for commit in after_snapshot
        }
        candidate_commit = changelog_commits.get(changelog_commit)
        if (
            candidate_commit is not None
            and candidate_commit.subject == "chore(release): prepare 0.1.0"
        ):
            after_snapshot = [
                commit
                for commit in after_snapshot
                if commit.sha != changelog_commit
            ]

        parsed = [CommitParser.parse(commit) for commit in (*historical, *after_snapshot)]
        return [commit for commit in parsed if commit is not None]

    def _last_changelog_commit(self, head: str) -> str:
        result = subprocess.run(
            [
                "git",
                "log",
                "-1",
                "--format=%H",
                head,
                "--",
                CHANGELOG_PATH.as_posix(),
            ],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def _sections(self, contents: str | None = None) -> list[str]:
        text = contents if contents is not None else self.path.read_text(encoding="utf-8")
        matches = list(SECTION.finditer(text))
        sections = []
        for index, match in enumerate(matches):
            end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
            sections.append(text[match.start() : end].strip())
        return sections

    @staticmethod
    def _section_version(section: str) -> str:
        first_line = section.splitlines()[0] if section else ""
        return first_line[3:].strip() if first_line.startswith("## ") else ""

    @staticmethod
    def _normalize_tag(tag: str) -> str:
        return tag[1:] if tag.startswith("v") else tag

    @staticmethod
    def _ordered(commits: list[ParsedCommit]) -> list[ParsedCommit]:
        return sorted(commits, key=lambda commit: (-commit.commit.timestamp, commit.commit.sha))

    @staticmethod
    def _entry(commit: ParsedCommit) -> str:
        scope = f"({commit.scope})" if commit.scope else ""
        return f"- **{commit.type}{scope}:** {commit.description} (`{commit.commit.sha[:8]}`)"

    def _breaking_entry(self, commit: ParsedCommit) -> str:
        scope = f" ({commit.scope})" if commit.scope else ""
        return (
            f"- **{commit.type}{scope}:** {commit.description} (`{commit.commit.sha[:8]}`)"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--unreleased", action="store_true", help="print pending changes")
    actions.add_argument("--release", metavar="VERSION", help="insert a generated release section")
    actions.add_argument("--sync-header", action="store_true", help="update the generated header")
    actions.add_argument("--check", action="store_true", help="verify published sections")
    parser.add_argument("--tag", help="require this release tag to have a changelog section")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    builder = ChangelogBuilder(args.root)
    try:
        if args.unreleased:
            print(builder.unreleased(), end="")
            return 0
        if args.release:
            errors = builder.release(args.release)
            if not errors:
                print(f"Generated CHANGELOG.md section for {args.release}.")
                return 0
        elif args.sync_header:
            builder.sync_header()
            print("Updated CHANGELOG.md header.")
            return 0
        else:
            errors = builder.check(args.tag)
            if not errors:
                print("CHANGELOG.md matches published release history.")
                return 0
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"could not validate changelog: {error}", file=sys.stderr)
        return 2
    print("\n".join(errors), file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
