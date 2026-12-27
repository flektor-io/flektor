#!/usr/bin/env python3
"""Report assistant attribution in a pull request: branch, actor, title, body and commits."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from check_dco import DcoChecker
from contribution_policy import commit_errors, pull_request_errors


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CORRECTION = (
    "To correct a title or description, edit the pull request. To correct a branch or a commit, "
    "do not rewrite shared history: open a replacement pull request from a new branch, or ask the "
    "owner. See CONTRIBUTING.md, Branches, commits and authorship."
)


def _command_data(text: str) -> str:
    # A workflow command ends at a newline, so fork text must not add one.
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", required=True, type=Path, help="pull_request event payload")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    parser.add_argument("--advisory", action="store_true", help="warn and succeed on findings")
    args = parser.parse_args()
    try:
        event = json.loads(args.event.read_text(encoding="utf-8"))
        errors, notes = pull_request_errors(event)
        pull_request = event["pull_request"]
        commits = DcoChecker(args.root).commits(
            pull_request["base"]["sha"], pull_request["head"]["sha"])
        errors += commit_errors(commits)
    except (OSError, KeyError, TypeError, ValueError, subprocess.CalledProcessError) as error:
        print(f"could not inspect the pull request: {type(error).__name__}", file=sys.stderr)
        return 2

    lines = [f"Contribution policy: {len(commits)} commits inspected, {len(errors)} findings."]
    lines += [f"- {error}" for error in errors]
    lines += [f"- Note: {note}" for note in notes]
    if errors:
        lines.append(CORRECTION)
    report = "\n".join(lines)
    print(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as output:
            output.write(report + "\n")
    if errors and args.advisory:
        for error in errors:
            print(f"::warning title=Contribution policy::{_command_data(error)}")
    return 1 if errors and not args.advisory else 0


if __name__ == "__main__":
    raise SystemExit(main())
