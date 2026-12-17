#!/usr/bin/env python3
"""Require a matching Signed-off-by trailer on each non-platform merge commit."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SIGNOFF = re.compile(r"^Signed-off-by:\s*(.*?)\s*<([^<>]+)>\s*$", re.IGNORECASE)
TRAILER = re.compile(r"^[A-Za-z][A-Za-z-]*:\s*.+$")
PLATFORM_MERGE = re.compile(r"^Merge pull request #\d+ from\s+\S+", re.IGNORECASE)


@dataclass(frozen=True)
class Commit:
    sha: str
    author_name: str
    author_email: str
    committer_name: str
    committer_email: str
    parents: tuple[str, ...]
    message: str

    @property
    def subject(self) -> str:
        lines = self.message.splitlines()
        return lines[0] if lines else ""

    @property
    def is_platform_merge(self) -> bool:
        return len(self.parents) > 1 and PLATFORM_MERGE.match(self.subject) is not None


class DcoChecker:
    LOG_FORMAT = "%H%x00%an%x00%ae%x00%cn%x00%ce%x00%P%x00%B%x1e"

    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root
        self._failures: list[Commit] = []

    def commits(self, base: str, head: str) -> list[Commit]:
        result = subprocess.run(
            ["git", "log", f"--format={self.LOG_FORMAT}", f"{base}..{head}"],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        )
        commits = []
        for record in result.stdout.split("\x1e"):
            fields = record.lstrip("\r\n").split("\x00", maxsplit=6)
            if len(fields) != 7 or not fields[0].strip():
                continue
            sha, author_name, author_email, committer_name, committer_email, parents, message = fields
            commits.append(
                Commit(
                    sha=sha.strip(),
                    author_name=author_name,
                    author_email=author_email,
                    committer_name=committer_name,
                    committer_email=committer_email,
                    parents=tuple(parents.split()),
                    message=message.strip("\r\n"),
                )
            )
        return commits

    @staticmethod
    def has_valid_signoff(commit: Commit) -> bool:
        if commit.is_platform_merge:
            return True
        identities = {
            (commit.author_name, commit.author_email),
            (commit.committer_name, commit.committer_email),
        }
        for line in DcoChecker._trailer_lines(commit.message):
            match = SIGNOFF.fullmatch(line.strip())
            if match and (match.group(1), match.group(2)) in identities:
                return True
        return False

    @staticmethod
    def _trailer_lines(message: str) -> list[str]:
        trailer_lines = []
        for line in reversed(message.rstrip().splitlines()):
            if not line.strip():
                if trailer_lines:
                    break
                continue
            if TRAILER.fullmatch(line):
                trailer_lines.append(line)
            elif trailer_lines and line[:1].isspace():
                trailer_lines.append(line.strip())
            else:
                break
        return list(reversed(trailer_lines))

    def check(self, base: str, head: str) -> bool:
        self._failures = [
            commit
            for commit in self.commits(base, head)
            if not self.has_valid_signoff(commit)
        ]
        return not self._failures

    def report(self) -> str:
        if not self._failures:
            return "Every commit has a matching Signed-off-by trailer."
        commits = "\n".join(f"- {commit.sha[:12]} {commit.subject}" for commit in self._failures)
        return (
            "Each commit must include Signed-off-by matching its author or committer. "
            "Add it with `git commit --amend -s` or rebase the affected commits.\n"
            + commits
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="base commit SHA for the pull request")
    parser.add_argument("--head", required=True, help="head commit SHA for the pull request")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    checker = DcoChecker(args.root)
    try:
        valid = checker.check(args.base, args.head)
    except subprocess.CalledProcessError as error:
        print(f"could not inspect pull request commits: {error}", file=sys.stderr)
        return 2
    print(checker.report(), file=sys.stdout if valid else sys.stderr)
    return 0 if valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
