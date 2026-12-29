#!/usr/bin/env python3
"""Lint new commit messages and maintain the phase-two history baseline."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from commit_history import ALLOWED_TYPES, HEADER, CommitHistory, GitCommit


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = Path("scripts/internal/commit-lint-baseline.txt")
IMPERATIVE_EXCEPTIONS = {"bring", "seed", "speed", "read", "spread", "lead"}


@dataclass(frozen=True)
class Violation:
    commit: GitCommit
    reason: str


class CommitLinter:
    def __init__(
        self,
        root: Path = REPOSITORY_ROOT,
        baseline_path: Path = BASELINE_PATH,
    ) -> None:
        self.root = root
        self.baseline_path = root / baseline_path
        self.history = CommitHistory(root)

    def commits(self, base: str, head: str) -> list[GitCommit]:
        return self.history.commits(f"{base}..{head}")

    def baseline(self) -> set[str]:
        if not self.baseline_path.is_file():
            return set()
        return {
            revision.strip().lower()
            for revision in self.baseline_path.read_text(encoding="utf-8").splitlines()
            if revision.strip()
        }

    def baseline_errors(self) -> list[str]:
        if not self.baseline_path.is_file():
            return [f"commit lint baseline is missing: {self.baseline_path.relative_to(self.root)}"]
        lines = [
            line.strip().lower()
            for line in self.baseline_path.read_text(encoding="utf-8").splitlines()
        ]
        errors = []
        if any(re.fullmatch(r"[0-9a-f]{40}", revision) is None for revision in lines):
            errors.append("commit lint baseline contains an invalid commit hash")
        if len(lines) != len(set(lines)):
            errors.append("commit lint baseline contains duplicate commit hashes")
        if not lines:
            errors.append("commit lint baseline must contain at least one commit hash")
        return errors

    def write_baseline(self) -> int:
        revisions = self.history.revisions()
        self.baseline_path.parent.mkdir(parents=True, exist_ok=True)
        contents = "".join(f"{revision}\n" for revision in revisions)
        self.baseline_path.write_text(contents, encoding="utf-8")
        return len(revisions)

    def violations(self, base: str, head: str) -> list[Violation]:
        baseline = self.baseline()
        violations = []
        for commit in self.commits(base, head):
            if commit.sha.lower() in baseline or commit.is_platform_merge:
                continue
            violations.extend(self._commit_violations(commit))
        return violations

    @staticmethod
    def _commit_violations(commit: GitCommit) -> list[Violation]:
        violations = []
        match = HEADER.fullmatch(commit.subject)
        if match is None:
            return [Violation(commit, "use type(scope): imperative summary")]
        commit_type = match.group("type")
        description = match.group("subject")
        if commit_type not in ALLOWED_TYPES:
            violations.append(Violation(commit, f"unsupported type '{commit_type}'"))
        if len(commit.subject) > 72:
            violations.append(Violation(commit, "subject exceeds 72 characters"))
        if description.endswith("."):
            violations.append(Violation(commit, "imperative summary must not end with a period"))
        if description[:1].isupper():
            violations.append(
                Violation(commit, "imperative summary must start with a lowercase verb")
            )
        first_word = re.split(r"\s+", description, maxsplit=1)[0].strip("`'\"(").lower()
        non_imperative = {
            "the", "a", "an", "this", "these", "those", "current", "updated", "improved"
        }
        if (first_word.endswith(("ed", "ing")) and first_word not in IMPERATIVE_EXCEPTIONS) or (
            first_word in non_imperative
        ):
            violations.append(Violation(commit, "summary must use the imperative mood"))
        return violations

    def report(self, violations: list[Violation]) -> str:
        if not violations:
            return "All new commits use valid Conventional Commit messages."
        details = "\n".join(
            f"- {violation.commit.sha[:12]} {violation.commit.subject}: {violation.reason}"
            for violation in violations
        )
        return (
            "Commit messages must use an allowed type, a lowercase imperative summary of at most "
            "72 characters. Mark incompatible changes with ! or a BREAKING CHANGE footer.\n"
            + details
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument(
        "--write-baseline",
        action="store_true",
        help="snapshot commits reachable from repository refs",
    )
    actions.add_argument("--check-baseline", action="store_true", help="validate baseline hashes")
    actions.add_argument("--base", help="base revision for a pull request")
    parser.add_argument("--head", help="head revision required with --base")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    if bool(args.base) != bool(args.head):
        parser.error("--base and --head must be supplied together")
    checker = CommitLinter(args.root)
    try:
        if args.write_baseline:
            count = checker.write_baseline()
            print(f"Recorded {count} commits in {checker.baseline_path.relative_to(args.root)}.")
            return 0
        if args.check_baseline:
            errors = checker.baseline_errors()
            if errors:
                print("\n".join(errors), file=sys.stderr)
                return 1
            print("Commit lint baseline hashes are valid.")
            return 0
        violations = checker.violations(args.base, args.head)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"could not inspect commit messages: {error}", file=sys.stderr)
        return 2
    valid = not violations
    print(checker.report(violations), file=sys.stdout if valid else sys.stderr)
    return 0 if valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
