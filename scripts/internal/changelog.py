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
    "against version tags; an untagged first section is a release candidate."
)
FIRST_RELEASE_VERSION = "0.1.0"
NOTES_DIRECTORY = Path("docs/releasing/notes")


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
        if version == FIRST_RELEASE_VERSION:
            return self._first_release_section()
        lines = [f"## {version}"]
        notes = self.root / NOTES_DIRECTORY / f"{version}.md"
        if notes.is_file():
            lines.extend(("", notes.read_text(encoding="utf-8").strip()))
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
        if len(lines) == 1:
            lines.extend(("", "No conventional commits in this release."))
        return "\n".join(lines).rstrip() + "\n"

    def _first_release_section(self) -> str:
        targets = ", ".join(f"`{target}`" for target in first_release_targets())
        lines = (
            f"## {FIRST_RELEASE_VERSION}",
            "",
            "First public release.",
            "",
            "### Workflows",
            "",
            "- Workflow graphs with dependencies, parallel execution, retries, approvals and compensation.",
            "- A deterministic Core: the same history always leads to the same decision.",
            "- Validation and planning of workflow documents, with deterministic expressions and built-in operators.",
            "- Workflow authoring and testing from TypeScript and Rust, and an optional Code extension.",
            "",
            "### Runtime and storage",
            "",
            "- In-memory execution for local development, tests and process-bound executions.",
            "- PostgreSQL persistence, so a Host resumes saved executions after a restart.",
            "- Cancellation, scheduling, durable schedules, batch operations and remote workers.",
            "",
            "### Connectors and plugins",
            "",
            "- First-party connectors: HTTP, S3, SQL, Shell, Docker, Kubernetes, SSH, Python, DataFrame, Data Validation, Decision Table, Reconcile, Messaging, Cache and Data Plane.",
            "- A neutral plugin API and signed plugin packages that Hosts verify before installing.",
            "",
            "### Packages",
            "",
            "- TypeScript SDK and its native runtime packages.",
            "- Rust crates for contracts, core, runtime, Host, plugin SDK and the SDK facade.",
            "- The `flektorctl` command line tool and native Host archives.",
            "",
            "### Support",
            "",
            f"- Native Host runtime artifacts target {targets}.",
            "- Durable workflow persistence is supported with PostgreSQL.",
            "- Flektor makes no latency, throughput, capacity, or service-level commitment.",
        )
        return "\n".join(lines) + "\n"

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
            existing is not None
            and existing == sections[0]
            and f"v{version}" not in self.tags.tags()
            and (bool(self.tags.tags()) or (version == FIRST_RELEASE_VERSION and len(sections) == 1))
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
        commits = self.commits(self.tags.range_since_latest())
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
            expected = self._first_release_section().strip()
            return [] if sections[0].strip() == expected else [
                "CHANGELOG.md 0.1.0 candidate differs from its generated commit history"
            ]
        if len(actual_versions) == len(expected_versions) + 1:
            errors = self._check_candidate(actual_versions.pop(0), sections.pop(0), tags[-1])
            if errors:
                return errors
        if actual_versions != list(reversed(expected_versions)):
            return [
                "CHANGELOG.md sections must match published version tags in newest-first order"
            ]
        for index, tag in enumerate(tags):
            version = self._normalize_tag(tag)
            if version == FIRST_RELEASE_VERSION:
                commits = []
            else:
                commits = self.commits(self.tags.range_for_tag(tag))
            expected = self.render(version, commits).strip()
            actual = sections[len(tags) - index - 1].strip()
            if actual != expected:
                return [f"CHANGELOG.md section for {tag} differs from generated commit history"]
        return []

    def _check_candidate(self, version: str, section: str, latest: str) -> list[str]:
        if not VERSION.fullmatch(version) or self.tags.parse(f"v{version}") <= self.tags.parse(latest):
            return [f"CHANGELOG.md may contain only a version newer than {latest} before its tag"]
        # The commit that writes the section cannot list its own hash.
        writers = self.history.touching(self.path.relative_to(self.root), f"{latest}..HEAD")
        heads = ["HEAD", *(f"{writer}^" for writer in writers)]
        if any(self.render(version, self.commits(f"{latest}..{head}")).strip() == section for head in heads):
            return []
        return [f"CHANGELOG.md {version} candidate differs from its generated commit history"]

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
