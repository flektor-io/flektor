#!/usr/bin/env python3
"""Generate or verify the notices shipped with Flektor SDK artifacts."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from third_party_licenses import NoticeGenerationPlan, REPOSITORY_ROOT


class NoticeCommand:
    def __init__(self, arguments: argparse.Namespace):
        self.arguments = arguments

    @classmethod
    def parse(cls, argv: list[str] | None = None) -> NoticeCommand:
        parser = argparse.ArgumentParser(description=__doc__)
        action = parser.add_mutually_exclusive_group(required=True)
        action.add_argument("--write", action="store_true", help="write generated notice files")
        action.add_argument("--check", action="store_true", help="fail when checked-in notices are stale")
        parser.add_argument("--repository-root", type=Path, default=REPOSITORY_ROOT)
        parser.add_argument("--native-output-dir", type=Path)
        return cls(parser.parse_args(argv))

    def run(self) -> int:
        plan = NoticeGenerationPlan(self.arguments.repository_root.resolve())
        try:
            errors = plan.update(self.arguments.write, self.arguments.native_output_dir)
        except (OSError, ValueError, subprocess.CalledProcessError, KeyError) as error:
            print(f"third-party notice generation failed: {error}", file=sys.stderr)
            return 1
        if errors:
            print("\n".join(errors), file=sys.stderr)
            return 1
        action = "wrote" if self.arguments.write else "verified"
        print(f"{action} {len(plan.OUTPUTS)} checked-in third-party notices")
        return 0


if __name__ == "__main__":
    raise SystemExit(NoticeCommand.parse().run())
