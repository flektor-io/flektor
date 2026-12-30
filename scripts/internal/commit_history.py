#!/usr/bin/env python3
"""Shared, deterministic Git history and Conventional Commit parsing."""

from __future__ import annotations

import re
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


ALLOWED_TYPES = frozenset(
    {"feat", "fix", "perf", "refactor", "docs", "build", "ci", "test", "chore"}
)
HEADER = re.compile(
    r"^(?P<type>[a-z]+)"
    r"(?:\((?P<scope>[a-z0-9][a-z0-9._/-]*)\))?"
    r"(?P<breaking>!)?: (?P<subject>\S.*)$"
)
TRAILER = re.compile(r"^(?P<name>[A-Za-z][A-Za-z -]*):\s*(?P<value>.+)$")
PLATFORM_MERGE = re.compile(r"^Merge pull request #\d+ from\s+\S+", re.IGNORECASE)
VERSION = re.compile(
    r"^v?(?P<major>0|[1-9]\d*)\."
    r"(?P<minor>0|[1-9]\d*)\.(?P<patch>0|[1-9]\d*)"
    r"(?:[-.](?P<prerelease>[0-9A-Za-z.-]+))?$"
)


def _records(output: str, field_count: int) -> Iterator[list[str]]:
    """Split `git log` output whose format joins fields with %x00 and ends in %x1e.

    Truncated records are skipped. Callers own field validation and message trimming.
    """
    for record in output.split("\x1e"):
        fields = record.lstrip("\r\n").split("\x00", maxsplit=field_count - 1)
        if len(fields) == field_count and fields[0]:
            yield fields


@dataclass(frozen=True)
class GitCommit:
    sha: str
    timestamp: int
    parents: tuple[str, ...]
    message: str

    @property
    def subject(self) -> str:
        lines = self.message.splitlines()
        return lines[0] if lines else ""

    @property
    def is_platform_merge(self) -> bool:
        return len(self.parents) > 1 and PLATFORM_MERGE.match(self.subject) is not None


@dataclass(frozen=True)
class ParsedCommit:
    commit: GitCommit
    type: str
    scope: str | None
    breaking: bool
    description: str


class CommitHistory:
    LOG_FORMAT = "%H%x00%ct%x00%P%x00%B%x1e"

    def __init__(self, root: Path) -> None:
        self.root = root

    def commits(self, revision_range: str = "HEAD") -> list[GitCommit]:
        result = subprocess.run(
            ["git", "log", "--reverse", f"--format={self.LOG_FORMAT}", revision_range],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        commits = []
        for sha, timestamp, parents, message in _records(result.stdout, 4):
            commits.append(
                GitCommit(
                    sha=sha,
                    timestamp=int(timestamp),
                    parents=tuple(parents.split()),
                    message=message.rstrip("\r\n"),
                )
            )
        return commits

    def revisions(self, ref: str | None = None) -> list[str]:
        target = ref or "--all"
        result = subprocess.run(
            ["git", "rev-list", "--reverse", target],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return [revision for revision in result.stdout.splitlines() if revision]

    def touching(self, path: Path, revision_range: str) -> list[str]:
        result = subprocess.run(
            ["git", "rev-list", revision_range, "--", path.as_posix()],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.split()

    def resolve(self, revision: str) -> str:
        result = subprocess.run(
            ["git", "rev-parse", "--verify", revision],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def tags(self) -> list[str]:
        result = subprocess.run(
            ["git", "tag", "--list"],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        return [tag for tag in result.stdout.splitlines() if tag]


class CommitParser:
    @classmethod
    def is_breaking(cls, commit: GitCommit) -> bool:
        match = HEADER.fullmatch(commit.subject)
        breaking_subject = match is not None and bool(match.group("breaking"))
        breaking_footer = any(
            line.startswith("BREAKING CHANGE:") for line in cls.trailer_lines(commit.message)
        )
        return breaking_subject or breaking_footer

    @staticmethod
    def trailer_values(message: str, name: str) -> list[str]:
        trailer_lines = []
        for line in reversed(message.rstrip().splitlines()):
            if not line.strip():
                if trailer_lines:
                    break
                continue
            if TRAILER.fullmatch(line.strip()):
                trailer_lines.append(line.strip())
            elif trailer_lines and line[:1].isspace():
                trailer_lines.append(line.strip())
            else:
                break
        prefix = f"{name}:"
        return [
            line[len(prefix) :].strip()
            for line in reversed(trailer_lines)
            if line.startswith(prefix)
        ]

    @classmethod
    def parse(cls, commit: GitCommit) -> ParsedCommit | None:
        lines = commit.message.splitlines()
        match = HEADER.fullmatch(lines[0]) if lines else None
        if match is None or match.group("type") not in ALLOWED_TYPES:
            return None
        return ParsedCommit(
            commit=commit,
            type=match.group("type"),
            scope=match.group("scope"),
            breaking=cls.is_breaking(commit),
            description=match.group("subject"),
        )

    @staticmethod
    def trailer_lines(message: str) -> list[str]:
        trailer_lines = []
        for line in reversed(message.rstrip().splitlines()):
            if not line.strip():
                if trailer_lines:
                    break
                continue
            if TRAILER.fullmatch(line.strip()):
                trailer_lines.append(line.strip())
            elif trailer_lines and line[:1].isspace():
                trailer_lines.append(line.strip())
            else:
                break
        return list(reversed(trailer_lines))


class VersionTagCatalog:
    def __init__(self, history: CommitHistory) -> None:
        self.history = history

    @staticmethod
    def parse(tag: str) -> tuple[int, int, int, int, tuple[tuple[int, int | str], ...]] | None:
        match = VERSION.fullmatch(tag)
        if match is None:
            return None
        prerelease = match.group("prerelease")
        identifiers = tuple(
            (0, int(identifier)) if identifier.isdigit() else (1, identifier)
            for identifier in re.split(r"[.-]", prerelease)
        ) if prerelease else ()
        return (
            int(match.group("major")),
            int(match.group("minor")),
            int(match.group("patch")),
            0 if prerelease else 1,
            identifiers,
        )

    def tags(self, ref: str = "HEAD") -> list[str]:
        tags = [tag for tag in self.history.tags() if self.parse(tag) is not None]
        reachable = []
        for tag in tags:
            result = subprocess.run(
                ["git", "merge-base", "--is-ancestor", tag, ref],
                cwd=self.history.root,
                capture_output=True,
                check=False,
                text=True,
            )
            if result.returncode == 0:
                reachable.append(tag)
        return sorted(reachable, key=lambda tag: (self.parse(tag), tag))

    def previous(self, tag: str, ref: str = "HEAD") -> str | None:
        tags = self.tags(ref)
        try:
            return tags[tags.index(tag) - 1] if tags.index(tag) > 0 else None
        except ValueError:
            return None

    def range_for_tag(self, tag: str) -> str:
        target_parent = f"{tag}^"
        self.history.resolve(target_parent)
        previous = self.previous(tag, tag)
        return f"{previous}..{target_parent}" if previous else target_parent

    def range_since_latest(self, head: str = "HEAD") -> str:
        tags = self.tags(head)
        return f"{tags[-1]}..{head}" if tags else head
